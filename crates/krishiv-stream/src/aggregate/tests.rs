// SPDX-License-Identifier: Apache-2.0
//! The `GROUP BY` operator over epochs, barriers, restores and a full pool.

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, Int32Array, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use futures::StreamExt as _;
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput, MomentRules};
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::MemoryBackend;
use krishiv_state::StateSnapshot;
use krishiv_state::key::{slot_end, slot_start};
use krishiv_types::stream::{EpochContext, QueryId, TaskId, WatermarkView};
use proptest::prelude::*;
use serde_json::{Map, Value, json};

use super::*;
use crate::state_layout::{RestoreFrom, test_layout};

mod goldens;
mod ttl;
mod windows;

/// A row: its key and value.
type Row<'a> = (Option<&'a str>, Option<i32>);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Utf8, true),
        Field::new("v", ArrowType::Int32, true),
    ]))
}

fn rows(rows: &[Row<'_>]) -> RecordBatch {
    let keys: StringArray = rows.iter().map(|row| row.0).collect();
    let values: Int32Array = rows.iter().map(|row| row.1).collect();
    RecordBatch::try_new(schema(), vec![Arc::new(keys), Arc::new(values)]).expect("a batch")
}

/// A spec over rows of `input`, grouped by the columns `keys`.
fn spec_of(
    backend: &Arc<MemoryBackend>,
    input: SchemaRef,
    keys: &[usize],
    aggregates: Vec<AggregateExpr>,
    output: StreamAggregateOutput,
) -> StreamAggregateSpec {
    let key_types = keys
        .iter()
        .map(|&key| DataType::from_arrow_field(input.field(key)).expect("a type"))
        .collect::<Vec<_>>();
    let name = StreamAggregate::state_name(&key_types, None).expect("a name");
    StreamAggregateSpec {
        operator: StateOperatorId(3),
        aggregate: AggregateSpec {
            input,
            group_by: keys.to_vec(),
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
        time: None,
        output,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: test_layout(&[name]),
        restore: None,
        event_time: None,
        ttl: TtlStart::default(),
    }
}

/// `spec` with the event time `time` among its keys, or none.
fn with_time(spec: StreamAggregateSpec, time: Option<StreamAggregateTime>) -> StreamAggregateSpec {
    let name = StreamAggregate::state_name(&spec.key_types, time).expect("a name");
    StreamAggregateSpec {
        time,
        layout: test_layout(&[name]),
        ..spec
    }
}

/// `count(*) AS c, sum(v) AS s`, by `k` or over all rows.
fn spec(
    backend: &Arc<MemoryBackend>,
    keyed: bool,
    output: StreamAggregateOutput,
) -> StreamAggregateSpec {
    let keys: &[usize] = if keyed { &[0] } else { &[] };
    let aggregates = vec![
        AggregateExpr::count_star("c"),
        AggregateExpr::new(AggregateFunction::Sum, 1, ArrowType::Int32, "s"),
    ];
    spec_of(backend, schema(), keys, aggregates, output)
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
        exec: exec.expect("a task context"),
    }
}

/// A cell as Spark's row JSON shows it.
fn cell(column: &dyn Array, row: usize) -> Value {
    if column.is_null(row) {
        return Value::Null;
    }
    match column.data_type() {
        ArrowType::Utf8 => json!(column.as_string::<i32>().value(row)),
        ArrowType::Utf8View => json!(column.as_string_view().value(row)),
        ArrowType::Int32 => json!(column.as_primitive::<Int32Type>().value(row)),
        ArrowType::Int64 => json!(column.as_primitive::<Int64Type>().value(row)),
        ArrowType::Float64 => match column.as_primitive::<Float64Type>().value(row) {
            value if value.is_nan() => json!("NaN"),
            value => json!(value),
        },
        ArrowType::Boolean => json!(column.as_boolean().value(row)),
        ArrowType::Timestamp(..) => {
            json!(column.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        ArrowType::Struct(fields) => {
            let columns = column.as_struct().columns();
            let cells = (fields.iter().zip(columns)).map(|(f, c)| (f.name().clone(), cell(c, row)));
            Value::Object(cells.collect())
        }
        ArrowType::List(_) => {
            let list = column.as_list::<i32>().value(row);
            (0..list.len()).map(|i| cell(&list, i)).collect()
        }
        other => panic!("no JSON for {other}"),
    }
}

/// The rows of `batches` as JSON objects without their NULLs, in the order of their text.
fn json_rows(batches: &[RecordBatch]) -> Vec<Value> {
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let cells: Map<String, Value> = batch
                .schema()
                .fields()
                .iter()
                .zip(batch.columns())
                .map(|(field, column)| (field.name().clone(), cell(column, row)))
                .collect();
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

/// What a barrier gave.
struct Emitted {
    batches: Vec<RecordBatch>,
    snapshots: Option<Vec<StateSnapshot>>,
    /// The groups the epoch updated.
    updated: usize,
}

/// One task of the operator, driven epoch by epoch.
struct Run {
    op: StreamAggregate,
    local: LocalState,
    epoch: u64,
}

impl Run {
    async fn new(spec: StreamAggregateSpec) -> Self {
        Self::with(spec, None, 0..KEY_GROUPS).await
    }

    async fn with(spec: StreamAggregateSpec, memory: Option<usize>, groups: Range<u32>) -> Self {
        let op = StreamAggregate::new(spec).expect("an operator");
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

    /// The query started again from `snapshots`, on the same backend.
    async fn restart(self, snapshots: Vec<StateSnapshot>) -> Self {
        let spec = StreamAggregateSpec {
            restore: RestoreFrom::for_tests(&snapshots),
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

    async fn begin(&mut self) {
        self.begin_at(i64::MIN, i64::MIN).await;
    }

    /// Starts an epoch with the watermarks for late events and for eviction, in microseconds.
    async fn begin_at(&mut self, late_us: i64, eviction_us: i64) {
        self.epoch += 1;
        let epoch = EpochContext {
            epoch: EpochId(self.epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkView {
                for_late_events_us: late_us,
                for_eviction_us: eviction_us,
            },
        };
        self.emit(EmitTrigger::EpochStart(Arc::new(epoch)))
            .await
            .expect("an epoch");
    }

    async fn try_push(&mut self, batch: RecordBatch) -> Result<OperatorOutput> {
        let batch = Batch::new(batch);
        self.try_push_within(&batch, 1 << 20).await
    }

    /// Offers `batch` as the driver does: each prefetched slice is processed before the next one.
    async fn try_push_within(&mut self, batch: &Batch, budget: usize) -> Result<OperatorOutput> {
        loop {
            let step = self.op.prefetch(0, batch, budget, &mut self.local).await?;
            let output = self.op.process(0, batch, &mut self.local)?;
            if step == PrefetchStep::Ready || !matches!(output, OperatorOutput::NeedMoreInput(_)) {
                return Ok(output);
            }
        }
    }

    async fn push(&mut self, batch: RecordBatch) {
        match self.try_push(batch).await.expect("a processed batch") {
            OperatorOutput::NeedMoreInput(None) => {}
            _ => panic!("a stream aggregate emits only at a barrier"),
        }
    }

    async fn barrier(&mut self, kind: BarrierKind) -> Emitted {
        let frame = BarrierFrame {
            epoch: EpochId(self.epoch),
            kind,
        };
        let mut batches = Vec::new();
        // One step may both emit and clear: count before it, and after it for the group without keys that a barrier touches.
        let mut updated = self.task().touched.len();
        loop {
            let step = self.emit(EmitTrigger::Barrier(frame)).await;
            updated = updated.max(self.task().touched.len());
            match step.expect("a barrier") {
                EmitStep::Batch(batch) => batches.push(batch.data().clone()),
                EmitStep::Continue => {}
                EmitStep::NeedMemory { .. } => panic!("the pool has no limit"),
                EmitStep::Done(snapshots) => {
                    return Emitted {
                        batches,
                        snapshots,
                        updated,
                    };
                }
            }
        }
    }

    /// One epoch over `input`: its output rows.
    async fn epoch(&mut self, input: &[Row<'_>], kind: BarrierKind) -> Vec<Value> {
        self.begin().await;
        self.push(rows(input)).await;
        json_rows(&self.barrier(kind).await.batches)
    }

    /// The groups in the state: committed or waiting for the next checkpoint, without the evicted ones, which only a
    /// checkpoint deletes from the committed state.
    async fn entries(&mut self) -> usize {
        let slot = self.op.place.slot;
        let task = self.task();
        let mut keys: BTreeSet<Bytes> = task.overlay.keys().cloned().collect();
        for group in task.groups.clone() {
            let group = KeyGroup::new(group).expect("a group");
            let (from, to) = (slot_start(group, slot), slot_end(group, slot));
            let mut found = task
                .handle
                .scan_range(KeyRef(&from), KeyRef(&to), LAST_COMMIT);
            while let Some(entry) = found.next().await {
                keys.insert(entry.expect("an entry").0);
            }
        }
        keys.retain(|key| !task.is_evicted(key));
        keys.len()
    }
}

use StreamAggregateOutput::{Append, Complete, Update};

#[tokio::test]
async fn update_emits_the_touched_groups_and_complete_all_of_them() {
    let first = [(Some("a"), Some(1)), (None, Some(2)), (Some("a"), None)];
    let second = [(Some("b"), None), (None, Some(5))];
    for output in [Update, Complete] {
        let mut run = Run::new(spec(&Arc::new(MemoryBackend::new()), true, output)).await;
        assert_eq!(
            run.epoch(&first, BarrierKind::EpochOnly).await,
            normal(vec![
                json!({"k": "a", "c": 2, "s": 1}),
                json!({"c": 1, "s": 2})
            ])
        );
        let mut expected = vec![json!({"k": "b", "c": 1}), json!({"c": 2, "s": 7})];
        if output == Complete {
            expected.push(json!({"k": "a", "c": 2, "s": 1}));
        }
        let expected = normal(expected);
        assert_eq!(run.epoch(&second, BarrierKind::Checkpoint).await, expected);
        // An epoch without rows updates nothing; the whole result is still the result.
        let idle = run.epoch(&[], BarrierKind::Checkpoint).await;
        assert_eq!(idle, if output == Complete { expected } else { vec![] });
    }
}

#[tokio::test]
async fn an_aggregate_without_keys_has_one_row_before_any_input() {
    for output in [Update, Complete] {
        let backend = Arc::new(MemoryBackend::new());
        let mut run = Run::new(spec(&backend, false, output)).await;
        assert_eq!(
            run.epoch(&[], BarrierKind::EpochOnly).await,
            [json!({"c": 0})]
        );
        let input = [(Some("a"), Some(4)), (None, None)];
        assert_eq!(
            run.epoch(&input, BarrierKind::Checkpoint).await,
            [json!({"c": 2, "s": 4})]
        );
        // Epochs without rows give the row again, from the committed state and from the overlay.
        for kind in [
            BarrierKind::EpochOnly,
            BarrierKind::EpochOnly,
            BarrierKind::Checkpoint,
            BarrierKind::Checkpoint,
        ] {
            assert_eq!(run.epoch(&[], kind).await, [json!({"c": 2, "s": 4})]);
        }
        // The task that does not own the row's key group has none.
        let owner = EMPTY_KEY_GROUP;
        let others = if owner == 0 { 1..KEY_GROUPS } else { 0..owner };
        let mut other = Run::with(spec(&backend, false, output), None, others).await;
        assert!(other.epoch(&[], BarrierKind::EpochOnly).await.is_empty());
    }
}

#[tokio::test]
async fn a_result_larger_than_a_batch_comes_in_parts() {
    let keys: Vec<String> = (0..20_000).map(|i| format!("k{i}")).collect();
    let input: Vec<Row<'_>> = keys.iter().map(|k| (Some(k.as_str()), Some(1))).collect();
    for output in [Update, Complete] {
        let mut run = Run::new(spec(&Arc::new(MemoryBackend::new()), true, output)).await;
        // The groups are read from the overlay, then from the committed state.
        for (count, kind) in [(1, BarrierKind::Checkpoint), (2, BarrierKind::EpochOnly)] {
            run.begin().await;
            run.push(rows(&input)).await;
            let out = run.barrier(kind).await;
            assert!(out.batches.len() >= 3);
            assert!(out.batches.iter().all(|b| b.num_rows() <= OUTPUT_ROWS));
            let found = json_rows(&out.batches);
            assert_eq!(found.len(), keys.len());
            assert!(found.iter().all(|row| row["c"] == count));
            let names: BTreeSet<&str> = found.iter().filter_map(|r| r["k"].as_str()).collect();
            assert_eq!(names, keys.iter().map(String::as_str).collect());
        }
    }
}

#[tokio::test]
async fn two_smaller_tasks_go_on_from_the_state_of_one() {
    let keys: Vec<String> = (0..200).map(|i| format!("k{i}")).collect();
    let input: Vec<Row<'_>> = keys.iter().map(|k| (Some(k.as_str()), Some(3))).collect();
    for output in [Update, Complete] {
        let backend = Arc::new(MemoryBackend::new());
        let good = spec(&backend, true, output);
        let mut run = Run::new(good.clone()).await;
        run.begin().await;
        run.push(rows(&input)).await;
        let snapshots = run.barrier(BarrierKind::Checkpoint).await.snapshots;
        let restore = snapshots.expect("snapshots");
        let mut found = Vec::new();
        for groups in [0..KEY_GROUPS / 2, KEY_GROUPS / 2..KEY_GROUPS] {
            let spec = StreamAggregateSpec {
                restore: RestoreFrom::for_tests(&restore),
                ..good.clone()
            };
            let mut run = Run::with(spec, None, groups.clone()).await;
            run.epoch = 1;
            let mine: Vec<Row<'_>> = input
                .iter()
                .filter(|row| {
                    let key: ArrayRef = Arc::new(StringArray::from(vec![row.0]));
                    let group = run.op.encoder.key_groups(&[key], 1).expect("a group")[0];
                    groups.contains(&u32::from(group))
                })
                .copied()
                .collect();
            assert!(!mine.is_empty() && mine.len() < 200);
            found.extend(run.epoch(&mine, BarrierKind::Checkpoint).await);
            // A row of the other task is a fault of the exchange.
            run.begin().await;
            assert!(run.try_push(rows(&input)).await.is_err());
        }
        assert_eq!(found.len(), 200);
        let names: BTreeSet<&str> = found.iter().filter_map(|r| r["k"].as_str()).collect();
        assert_eq!(names, keys.iter().map(String::as_str).collect());
        assert!(found.iter().all(|row| row["c"] == 2 && row["s"] == 6));
    }
}

#[tokio::test]
async fn a_full_pool_asks_for_memory_and_changes_nothing() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::with(spec(&backend, true, Update), Some(64), 0..KEY_GROUPS).await;
    run.begin().await;
    let input = rows(&[(Some("a"), Some(5)), (Some("b"), Some(5))]);
    match run.try_push(input.clone()).await.expect("an answer") {
        OperatorOutput::NeedMemory { bytes } => assert!(bytes > 0),
        _ => panic!("two groups do not fit 64 bytes"),
    }
    let task = run.task();
    assert!(task.cursor.is_some() && task.overlay.is_empty() && task.touched.is_empty());
    // The driver offers the batch again without another prefetch.
    let again = run
        .op
        .process(0, &Batch::new(input), &mut run.local)
        .expect("an answer");
    assert!(matches!(again, OperatorOutput::NeedMemory { .. }));
}

#[tokio::test]
async fn calls_out_of_order_are_errors() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(spec(&backend, true, Update)).await;
    let input = rows(&[(Some("a"), Some(5))]);
    assert!(run.try_push(input.clone()).await.is_err(), "no epoch");
    run.begin().await;
    let batch = Batch::new(input);
    assert!(
        run.op.process(0, &batch, &mut run.local).is_err(),
        "no prefetch"
    );
    run.op
        .prefetch(0, &batch, 1, &mut run.local)
        .await
        .expect("a prefetch");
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
    let good = spec(&Arc::new(MemoryBackend::new()), true, Update);
    let key_types = Vec::new();
    assert!(StreamAggregate::new(StreamAggregateSpec { key_types, ..good }).is_err());
}

#[tokio::test]
async fn a_damaged_value_is_an_error() {
    let damaged: [&'static [u8]; 4] = [&[], &[9, 1, 2], &[0], &[0, 0, 0, 0xff, 0xff, 0xff]];
    for value in damaged {
        let mut run = Run::new(spec(&Arc::new(MemoryBackend::new()), true, Update)).await;
        run.begin().await;
        let input = rows(&[(Some("a"), Some(5))]);
        let key = run
            .op
            .state_keys(&input.columns()[..1], 1, &(0..KEY_GROUPS))
            .expect("a key")
            .remove(0);
        run.task().overlay.put(key, Bytes::from_static(value));
        assert!(run.try_push(input).await.is_err(), "{value:?}");
    }
}

/// An epoch: its batches of a key and a value, whether it ends in a checkpoint, and whether the query then restarts.
type Epochs = Vec<(Vec<Vec<(Option<u8>, Option<i32>)>>, bool, bool)>;

fn epochs() -> impl Strategy<Value = Epochs> {
    let row = (
        proptest::option::weighted(0.9, 0u8..12),
        proptest::option::weighted(0.8, any::<i32>()),
    );
    let batches = prop::collection::vec(prop::collection::vec(row, 0..12), 0..4);
    prop::collection::vec((batches, any::<bool>(), any::<bool>()), 1..8)
}

/// What Spark does, one row at a time over a map from the key to its count and sum.
fn check_against_the_reference(
    keyed: bool,
    output: StreamAggregateOutput,
    epochs: &Epochs,
) -> std::result::Result<(), TestCaseError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|error| TestCaseError::fail(error.to_string()))?;
    runtime.block_on(async {
        let mut run = Run::new(spec(&Arc::new(MemoryBackend::new()), keyed, output)).await;
        let mut model: BTreeMap<Option<String>, (i64, Option<i64>)> = BTreeMap::new();
        for (batches, checkpoint, restart) in epochs {
            run.begin().await;
            let mut touched = BTreeSet::new();
            // Spark's partial aggregate without keys makes a row of any input, also of none.
            if !keyed {
                model.entry(None).or_insert((0, None));
                touched.insert(None);
            }
            for batch in batches {
                let named: Vec<(Option<String>, Option<i32>)> = batch
                    .iter()
                    .map(|(k, v)| (k.map(|k| format!("k{k}")), *v))
                    .collect();
                let input: Vec<Row<'_>> = named.iter().map(|(k, v)| (k.as_deref(), *v)).collect();
                run.push(rows(&input)).await;
                for (k, v) in named {
                    let key = k.filter(|_| keyed);
                    let group = model.entry(key.clone()).or_insert((0, None));
                    group.0 += 1;
                    if let Some(v) = v {
                        group.1 = Some(group.1.unwrap_or(0) + i64::from(v));
                    }
                    touched.insert(key);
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
                .filter(|(key, _)| output == Complete || touched.contains(*key))
                .map(|(k, (c, s))| json!({"k": k, "c": c, "s": s}))
                .collect();
            prop_assert_eq!(json_rows(&out.batches), normal(expected));
            prop_assert_eq!(out.updated, touched.len());
            prop_assert_eq!(run.entries().await, model.len());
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
    fn update_matches_the_reference(keyed in any::<bool>(), epochs in epochs()) {
        check_against_the_reference(keyed, Update, &epochs)?;
    }

    #[test]
    fn complete_matches_the_reference(keyed in any::<bool>(), epochs in epochs()) {
        check_against_the_reference(keyed, Complete, &epochs)?;
    }
}

#[tokio::test]
async fn a_batch_over_the_prefetch_budget_is_folded_in_slices() {
    let mut run = Run::new(spec(&Arc::new(MemoryBackend::new()), true, Complete)).await;
    let keys: Vec<String> = (0..PREFETCH_ROWS).map(|n| format!("k{n}")).collect();
    let input: Vec<Row<'_>> = (keys.iter().chain(&keys))
        .map(|key| (Some(key.as_str()), Some(1)))
        .collect();
    run.begin().await;
    run.barrier(BarrierKind::Checkpoint).await;
    run.begin().await;
    run.push(rows(&input)).await;
    run.barrier(BarrierKind::Checkpoint).await;
    run.begin().await;
    let batch = Batch::new(rows(&input));
    let first = run.op.prefetch(0, &batch, 1, &mut run.local).await;
    assert_eq!(first.expect("a prefetch"), PrefetchStep::More);
    assert!(run.task().pinned.size() > 0);
    run.try_push_within(&batch, 1).await.expect("every slice");
    assert_eq!(run.task().pinned.size(), 0);
    let out = json_rows(&run.barrier(BarrierKind::Checkpoint).await.batches);
    assert_eq!(out.len(), PREFETCH_ROWS);
    assert!(
        out.iter().all(|row| row["c"] == 4 && row["s"] == 4),
        "{out:?}"
    );
}

#[test]
fn a_collated_grouping_key_is_refused() {
    let ty = "string collate utf8_lcase"
        .parse::<DataType>()
        .expect("a type");
    let input: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
        ty.to_arrow_field("k", true),
    ]));
    let count = vec![AggregateExpr::count_star("c")];
    let spec = spec_of(&Arc::new(MemoryBackend::new()), input, &[0], count, Update);
    let refused = StreamAggregate::new(spec).map(|_| ());
    let class = refused.expect_err("refused").error_class();
    assert_eq!(
        class,
        krishiv_common::error::ErrorClass::KrishivUnsupportedFeature
    );
}

/// An epoch without rows writes no state, also when the watermark moves.
#[tokio::test]
async fn an_epoch_without_rows_writes_nothing() {
    let mut run = Run::new(spec(&Arc::default(), true, Update)).await;
    run.begin().await;
    run.push(rows(&[(Some("a"), Some(1))])).await;
    let first = run.barrier(BarrierKind::Checkpoint).await.snapshots;
    assert!(first.is_some());
    for watermark in [i64::MIN, 0, 5_000_000] {
        run.begin_at(watermark, watermark).await;
        let idle = run.barrier(BarrierKind::Checkpoint).await.snapshots;
        assert_eq!(idle, first);
    }
}
