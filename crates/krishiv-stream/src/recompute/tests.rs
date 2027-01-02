// SPDX-License-Identifier: Apache-2.0
//! The recomputed aggregate over barriers, checkpoints, restores and a full pool, and against a full `GROUP BY` of the
//! rows that are left.

use arrow_array::{Array, BooleanArray, Float64Array, StringArray};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType as ArrowType, Field};
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput, MomentRules};
use krishiv_exec::physical::{AggregatePlan, OperatorId, PhysNode, RangeNode, StreamAggregatePlan};
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::MemoryBackend;
use krishiv_state::StateSnapshot;
use krishiv_types::parse_data_type;
use krishiv_types::stream::{EpochContext, TaskId, WatermarkView};
use proptest::prelude::*;

use super::lower::{recompute_spec, recompute_state_names};
use super::*;
use crate::aggregate::lower::StreamAggregateEval;
use crate::ivm_state::dropped;
use crate::state_layout::{RestoreFrom, test_layout};

/// A change: its key, its value and its weight.
type Change = (Option<&'static str>, Option<i64>, i64);
/// The weight a sink holds for each output row.
type Sink = BTreeMap<Vec<Option<String>>, i64>;

/// `k`, `v`, `v / 2` as a double and `v > 10`.
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Utf8, true),
        Field::new("v", ArrowType::Int64, true),
        Field::new("half", ArrowType::Float64, true),
        Field::new("big", ArrowType::Boolean, true),
    ]))
}

fn half(value: i64) -> f64 {
    #[expect(clippy::cast_precision_loss, reason = "the tests' values are exact")]
    let value = value as f64;
    value / 2.0
}

fn batch(changes: &[Change]) -> Batch {
    let keys: StringArray = changes.iter().map(|c| c.0).collect();
    let values: Int64Array = changes.iter().map(|c| c.1).collect();
    let halves: Float64Array = changes.iter().map(|c| c.1.map(half)).collect();
    let big: BooleanArray = changes.iter().map(|c| c.1.map(|v| v > 10)).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(keys),
        Arc::new(values),
        Arc::new(halves),
        Arc::new(big),
    ];
    let data = RecordBatch::try_new(schema(), columns).expect("a batch");
    let weights = Int64Array::from_iter_values(changes.iter().map(|c| c.2));
    Batch::with_weights(data, Weights::Column(weights)).expect("a delta")
}

fn min() -> AggregateExpr {
    AggregateExpr::new(AggregateFunction::Min, 1, ArrowType::Int64, "min")
}

fn max() -> AggregateExpr {
    AggregateExpr::new(AggregateFunction::Max, 1, ArrowType::Int64, "max")
}

fn sum_half() -> AggregateExpr {
    AggregateExpr::new(AggregateFunction::Sum, 2, ArrowType::Float64, "sum")
}

/// `min(v), max(v), sum(half), count(*), count(v) FILTER (WHERE big)`.
fn every_aggregate() -> Vec<AggregateExpr> {
    let mut filtered = AggregateExpr::new(AggregateFunction::Count, 1, ArrowType::Int64, "big");
    filtered.mask = Some(3);
    vec![
        min(),
        max(),
        sum_half(),
        AggregateExpr::count_star("c"),
        filtered,
    ]
}

/// `aggregates`, by `k` or over all rows.
fn spec(
    backend: &Arc<MemoryBackend>,
    keyed: bool,
    aggregates: Vec<AggregateExpr>,
) -> StreamRecomputeSpec {
    let key_types = if keyed {
        vec![DataType::String]
    } else {
        Vec::new()
    };
    let names =
        StreamRecomputeGroups::state_names(StateOperatorId(6), &key_types).expect("the names");
    StreamRecomputeSpec {
        distinct: vec![false; aggregates.len()],
        operator: StateOperatorId(6),
        aggregate: AggregateSpec {
            input: schema(),
            group_by: if keyed { vec![0] } else { Vec::new() },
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
        late: LateRetraction::Error,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: test_layout(&names),
        restore: None,
    }
}

/// `every_aggregate`, then `count(DISTINCT v), sum(DISTINCT v)`.
fn distinct_spec(backend: &Arc<MemoryBackend>, keyed: bool) -> StreamRecomputeSpec {
    let mut aggregates = every_aggregate();
    aggregates.extend([
        AggregateExpr::new(AggregateFunction::Count, 1, ArrowType::Int64, "values"),
        AggregateExpr::new(AggregateFunction::Sum, 1, ArrowType::Int64, "total"),
    ]);
    let mut spec = spec(backend, keyed, aggregates);
    let plain = spec.distinct.len() - 2;
    spec.distinct[plain..].fill(true);
    spec
}

fn context(memory: Option<usize>) -> StreamTaskContext {
    let exec = match memory {
        Some(limit) => limited_task_context(limit),
        None => standalone_task_context(),
    };
    StreamTaskContext {
        query: krishiv_types::stream::QueryId(1),
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation: 0,
        writer: crate::WriterId([1; 16]),
        conf: Arc::default(),
        key_groups: 0..KEY_GROUPS,
        released: crate::released::ReleasedThrough::default(),
        exec: exec.expect("a task context"),
    }
}

fn epoch_start(epoch: u64) -> EmitTrigger {
    EmitTrigger::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(epoch),
        batch_timestamp_us: 0,
        watermark: WatermarkView {
            for_late_events_us: i64::MIN,
            for_eviction_us: i64::MIN,
        },
    }))
}

fn barrier(epoch: u64, kind: BarrierKind) -> EmitTrigger {
    EmitTrigger::Barrier(BarrierFrame {
        epoch: EpochId(epoch),
        kind,
    })
}

/// One task of the operator, driven epoch by epoch.
struct Run {
    op: StreamRecomputeGroups,
    local: LocalState,
    epoch: u64,
    sink: Sink,
}

impl Run {
    async fn new(spec: StreamRecomputeSpec) -> Self {
        let op = StreamRecomputeGroups::new(spec).expect("an operator");
        let local = op.local_state(&context(None)).await.expect("a task");
        Self {
            op,
            local,
            epoch: 0,
            sink: Sink::new(),
        }
    }

    /// The same query, started again from `restore`.
    async fn restart(self, spec: StreamRecomputeSpec, restore: Vec<StateSnapshot>) -> Self {
        Self {
            epoch: self.epoch,
            sink: self.sink,
            ..Self::new(StreamRecomputeSpec {
                restore: RestoreFrom::for_tests(&restore),
                ..spec
            })
            .await
        }
    }

    /// Runs one epoch and adds its output to the sink. Returns the number of rows it emitted and any snapshots.
    async fn epoch(
        &mut self,
        batches: &[&[Change]],
        kind: BarrierKind,
    ) -> Result<(usize, Vec<StateSnapshot>)> {
        self.epoch += 1;
        self.op
            .emit(&epoch_start(self.epoch), &mut self.local)
            .await?;
        for changes in batches {
            let step = self.op.process(0, &batch(changes), &mut self.local)?;
            assert!(
                matches!(step, OperatorOutput::NeedMoreInput(None)),
                "{step:?}"
            );
        }
        let barrier = barrier(self.epoch, kind);
        let mut emitted = 0;
        loop {
            match self.op.emit(&barrier, &mut self.local).await? {
                EmitStep::Batch(output) => {
                    let width = output.data().num_columns();
                    let (columns, weights) = concat(&[output], width)?;
                    emitted += weights.len();
                    for (row, weight) in weights.into_iter().enumerate() {
                        let value = |column: &ArrayRef| {
                            let text = || array_value_to_string(column, row).expect("a value");
                            column.is_valid(row).then(text)
                        };
                        *self
                            .sink
                            .entry(columns.iter().map(value).collect())
                            .or_default() += weight;
                    }
                }
                EmitStep::Done(snapshots) => {
                    self.sink.retain(|_, weight| *weight != 0);
                    return Ok((emitted, snapshots.unwrap_or_default()));
                }
                other => return Err(internal(format!("unexpected step {other:?}"))),
            }
        }
    }

    /// An epoch without a checkpoint that must pass; returns the number of rows it emitted.
    async fn step(&mut self, batches: &[&[Change]]) -> usize {
        let (emitted, snapshots) = self
            .epoch(batches, BarrierKind::EpochOnly)
            .await
            .expect("an epoch");
        assert!(snapshots.is_empty(), "no checkpoint, no snapshot");
        emitted
    }

    async fn checkpoint(&mut self, batches: &[&[Change]]) -> Vec<StateSnapshot> {
        let (_, snapshots) = self
            .epoch(batches, BarrierKind::Checkpoint)
            .await
            .expect("a checkpoint");
        assert_eq!(snapshots.len(), 1, "one state instance");
        snapshots
    }

    fn held(&mut self) -> usize {
        task_of(&mut self.local).expect("the task").memory.size()
    }
}

/// A sink that holds each of `rows` once.
fn sink(rows: &[&[Option<&str>]]) -> Sink {
    rows.iter()
        .map(|row| (row.iter().map(|v| v.map(str::to_owned)).collect(), 1))
        .collect()
}

const A: Option<&str> = Some("a");
const B: Option<&str> = Some("b");

#[tokio::test]
async fn a_retracted_extreme_uncovers_the_next_one() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, every_aggregate())).await;
    let emitted = run
        .step(&[
            &[(A, Some(1), 1), (A, Some(20), 1), (A, None, 1)],
            &[(A, Some(5), 1), (B, Some(4), 1)],
        ])
        .await;
    assert_eq!(emitted, 2, "one new row a group");
    let b = [B, Some("4"), Some("4"), Some("2.0"), Some("1"), Some("0")];
    assert_eq!(
        run.sink,
        sink(&[
            &[A, Some("1"), Some("20"), Some("13.0"), Some("4"), Some("1")],
            &b
        ])
    );
    let emitted = run.step(&[&[(A, Some(1), -1)], &[(A, Some(20), -1)]]).await;
    assert_eq!(
        emitted, 2,
        "the old row and the new one of `a`, none of `b`"
    );
    assert_eq!(
        run.sink,
        sink(&[
            &[A, Some("5"), Some("5"), Some("2.5"), Some("2"), Some("0")],
            &b
        ])
    );
}

#[tokio::test]
async fn a_float_sum_keeps_no_residue_of_a_retracted_row() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![sum_half()])).await;
    // 1e16 + 1 is 1e16 in a double.
    let huge = Some(20_000_000_000_000_000);
    run.step(&[&[(A, huge, 1), (A, Some(2), 1)]]).await;
    run.step(&[&[(A, huge, -1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("1.0")]]));
}

#[tokio::test]
async fn an_unchanged_row_is_not_emitted() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![min(), max()])).await;
    run.step(&[&[(A, Some(1), 1), (A, Some(9), 1)]]).await;
    assert_eq!(run.step(&[&[(A, Some(5), 1)]]).await, 0);
    assert_eq!(run.step(&[&[(A, Some(9), 1), (A, Some(9), -1)]]).await, 0);
    // The row that changed nothing was stored all the same.
    assert_eq!(run.step(&[&[(A, Some(9), -1)]]).await, 2);
    assert_eq!(run.sink, sink(&[&[A, Some("1"), Some("5")]]));
}

#[tokio::test]
async fn an_emptied_group_is_retracted_and_may_come_back() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![max()])).await;
    run.step(&[&[(A, Some(1), 2), (None, Some(3), 1)]]).await;
    assert_eq!(
        run.sink,
        sink(&[&[A, Some("1")], &[None, Some("3")]]),
        "a NULL key is a group"
    );
    assert_eq!(run.step(&[&[(A, Some(1), -2)]]).await, 1);
    assert_eq!(run.sink, sink(&[&[None, Some("3")]]));
    run.checkpoint(&[&[(None, Some(3), -1)]]).await;
    assert_eq!(run.sink, Sink::new());
    run.step(&[&[(A, None, 1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, None]]));
}

#[tokio::test]
async fn a_global_aggregate_always_has_one_row() {
    let backend = Arc::new(MemoryBackend::default());
    let all = || spec(&backend, false, every_aggregate());
    let empty = sink(&[&[None, None, None, Some("0"), Some("0")]]);
    let mut run = Run::new(all()).await;
    assert_eq!(run.step(&[]).await, 1);
    assert_eq!(run.sink, empty, "before any input");
    assert_eq!(run.step(&[]).await, 0, "once");
    run.step(&[&[(A, Some(12), 1), (B, Some(2), 1)]]).await;
    assert_eq!(
        run.sink,
        sink(&[&[Some("2"), Some("12"), Some("7.0"), Some("2"), Some("1")]])
    );
    let snapshots = run
        .checkpoint(&[&[(A, Some(12), -1), (B, Some(2), -1)]])
        .await;
    assert_eq!(run.sink, empty, "after the last row left");
    let mut run = run.restart(all(), snapshots).await;
    assert_eq!(run.step(&[]).await, 0, "a restored task has sent its row");
    assert_eq!(run.sink, empty);
}

#[tokio::test]
async fn an_aggregate_without_arguments_counts_rows() {
    let backend = Arc::new(MemoryBackend::default());
    for keyed in [false, true] {
        let count = vec![AggregateExpr::count_star("c")];
        let mut run = Run::new(spec(&backend, keyed, count)).await;
        run.step(&[&[(A, Some(1), 2), (A, None, 1)]]).await;
        run.step(&[&[(A, Some(1), -1)]]).await;
        let row: &[Option<&str>] = if keyed { &[A, Some("2")] } else { &[Some("2")] };
        assert_eq!(run.sink, sink(&[row]));
    }
}

#[tokio::test]
async fn a_group_larger_than_a_chunk_is_folded_whole() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, every_aggregate())).await;
    // One row with more copies than a chunk has rows, then more rows than a chunk.
    run.step(&[&[(A, Some(2), 20_000), (A, Some(4), 1)]]).await;
    assert_eq!(
        run.sink,
        sink(&[&[
            A,
            Some("2"),
            Some("4"),
            Some("20002.0"),
            Some("20001"),
            Some("0")
        ]])
    );
    let many: Vec<Change> = (0..10_000).map(|v| (B, Some(v), 1)).collect();
    let mut run = Run::new(spec(
        &backend,
        true,
        vec![min(), max(), AggregateExpr::count_star("c")],
    ))
    .await;
    run.step(&[&many]).await;
    assert_eq!(
        run.sink,
        sink(&[&[B, Some("0"), Some("9999"), Some("10000")]])
    );
}

#[tokio::test]
async fn equal_keys_that_are_not_identical_are_one_group() {
    let backend = Arc::new(MemoryBackend::default());
    let lcase = parse_data_type("string collate utf8_lcase").expect("a type");
    let key_types = vec![lcase];
    let names = StreamRecomputeGroups::state_names(StateOperatorId(6), &key_types);
    let mut run = Run::new(StreamRecomputeSpec {
        key_types,
        layout: test_layout(&names.expect("the names")),
        ..spec(&backend, true, vec![max()])
    })
    .await;
    let upper = Some("A");
    run.step(&[&[(A, Some(1), 1)]]).await;
    run.step(&[&[(upper, Some(2), 1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("2")]]), "the key sent is kept");
    run.step(&[&[(A, Some(1), -1)]]).await;
    assert_eq!(
        run.sink,
        sink(&[&[upper, Some("2")]]),
        "until no row has it"
    );
}

#[tokio::test]
async fn a_retraction_may_come_before_its_insertion_in_one_epoch() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![max()])).await;
    let emitted = run
        .step(&[&[(A, Some(1), -1)], &[(A, Some(1), 1), (B, Some(2), 1)]])
        .await;
    assert_eq!(emitted, 1);
    assert_eq!(run.sink, sink(&[&[B, Some("2")]]));
}

#[tokio::test]
async fn a_late_retraction_follows_the_policy() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![max()])).await;
    run.epoch(&[&[(A, Some(1), -1)]], BarrierKind::EpochOnly)
        .await
        .expect_err("`error` refuses it");

    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(StreamRecomputeSpec {
        late: LateRetraction::WarnDrop,
        ..spec(&backend, true, vec![max()])
    })
    .await;
    run.step(&[&[(A, Some(1), -1), (B, Some(2), 1)]]).await;
    assert_eq!(dropped(&run.op.take_late(&mut run.local)), 1);
    run.step(&[&[(A, Some(1), 1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("1")], &[B, Some("2")]]));
}

#[tokio::test]
async fn a_restored_task_goes_on_from_the_committed_rows() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![max()])).await;
    // The first epoch has no checkpoint of its own: the next one commits its writes.
    run.step(&[&[(A, Some(1), 1), (A, Some(3), 1)]]).await;
    let snapshots = run.checkpoint(&[&[(B, Some(1), 1)]]).await;

    let mut run = run
        .restart(spec(&backend, true, vec![max()]), snapshots)
        .await;
    assert_eq!(run.step(&[&[(A, Some(3), -1)]]).await, 2);
    assert_eq!(run.sink, sink(&[&[A, Some("1")], &[B, Some("1")]]));
}

#[tokio::test]
async fn a_full_pool_asks_for_memory() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamRecomputeGroups::new(spec(&backend, true, vec![max()])).expect("an operator");
    let mut local = op.local_state(&context(Some(1))).await.expect("a task");
    op.emit(&epoch_start(1), &mut local)
        .await
        .expect("an epoch");
    let step = op
        .process(0, &batch(&[(A, Some(1), 1)]), &mut local)
        .expect("a step");
    assert!(
        matches!(step, OperatorOutput::NeedMemory { .. }),
        "{step:?}"
    );
}

#[tokio::test]
async fn the_memory_of_an_epoch_is_given_back_at_the_checkpoint() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, every_aggregate())).await;
    run.step(&[&[(A, Some(1), 1)]]).await;
    assert!(run.held() > 0, "the writes wait for the checkpoint");
    run.checkpoint(&[]).await;
    assert_eq!(run.held(), 0);
}

/// What a barrier builds is charged before it is built: a Δ that fits the pool, but whose evaluation does not, is
/// refused as often as it is tried and keeps its rows, so a retry with enough memory can still run it.
#[tokio::test]
async fn a_barrier_that_does_not_fit_the_pool_asks_for_memory() {
    let changes = vec![(A, Some(1), 1); 4096];
    for (limit, fits) in [(None, true), (Some(512 * 1024), false)] {
        let backend = Arc::new(MemoryBackend::default());
        let op =
            StreamRecomputeGroups::new(spec(&backend, true, vec![max()])).expect("an operator");
        let mut local = op.local_state(&context(limit)).await.expect("a task");
        op.emit(&epoch_start(1), &mut local)
            .await
            .expect("an epoch");
        let step = op.process(0, &batch(&changes), &mut local).expect("a step");
        assert!(
            matches!(step, OperatorOutput::NeedMoreInput(None)),
            "{step:?}"
        );
        let held = task_of(&mut local).expect("the task").memory.size();
        let barrier = barrier(1, BarrierKind::EpochOnly);
        for _ in 0..2 {
            let step = op.emit(&barrier, &mut local).await.expect("a step");
            if fits {
                assert!(!matches!(step, EmitStep::NeedMemory { .. }), "{step:?}");
                break;
            }
            assert!(matches!(step, EmitStep::NeedMemory { .. }), "{step:?}");
            let task = task_of(&mut local).expect("the task");
            assert_eq!(task.memory.size(), held, "only the Δ is still held");
        }
    }
}

/// A row of a large weight is folded in few steps, not copy by copy.
#[tokio::test]
async fn a_row_with_a_large_weight_is_folded_by_doubling() {
    let backend = Arc::new(MemoryBackend::default());
    let aggregates = vec![max(), sum_half(), AggregateExpr::count_star("c")];
    let mut run = Run::new(spec(&backend, true, aggregates)).await;
    run.step(&[&[(A, Some(2), 1_000_000_007), (A, Some(4), 1)]])
        .await;
    assert_eq!(
        run.sink,
        sink(&[&[A, Some("4"), Some("1000000009.0"), Some("1000000008")]])
    );
}

/// A touched group whose output row stays the same writes its stored rows only.
#[tokio::test]
async fn an_unchanged_output_row_is_not_written_again() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![max()])).await;
    run.checkpoint(&[&[(A, Some(3), 1)]]).await;
    assert_eq!(run.step(&[&[(A, Some(1), 1)]]).await, 0);
    let task = task_of(&mut run.local).expect("the task");
    assert!(task.rows.overlay.held_bytes() > 0);
    assert_eq!(task.out.overlay.held_bytes(), 0);
}

/// The output schema of a float inside a grouping column is that of the plan, not of the normalized key.
#[tokio::test]
async fn a_distinct_value_is_folded_once_whatever_its_weight() {
    let backend = Arc::new(MemoryBackend::default());
    let counted = || {
        let count = AggregateExpr::new(AggregateFunction::Count, 1, ArrowType::Int64, "n");
        let mut spec = spec(
            &backend,
            true,
            vec![max(), count, AggregateExpr::count_star("c")],
        );
        spec.distinct = vec![false, true, false];
        spec
    };
    let mut run = Run::new(counted()).await;
    run.step(&[&[(A, Some(1), 20_000), (A, Some(2), 2)], &[(A, None, 1)]])
        .await;
    let row = [A, Some("2"), Some("2"), Some("20003")];
    assert_eq!(run.sink, sink(&[&row]));
    let snapshots = run.checkpoint(&[&[(A, Some(1), -19_999)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("2"), Some("2"), Some("4")]]));
    let mut run = run.restart(counted(), snapshots).await;
    run.step(&[&[(A, Some(2), -2)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("1"), Some("1"), Some("2")]]));
}

/// More values than one decoded chunk holds: a value seen in one chunk is known in the next.
#[tokio::test]
async fn distinct_values_are_compared_over_every_chunk() {
    let backend = Arc::new(MemoryBackend::default());
    // `big` is the distinct argument, so the stored rows of one value of it are far apart.
    let mut big = AggregateExpr::new(AggregateFunction::Count, 3, ArrowType::Boolean, "n");
    big.args = vec![3];
    let mut spec = spec(&backend, false, vec![max(), big]);
    spec.distinct = vec![false, true];
    let mut run = Run::new(spec).await;
    let rows: Vec<Change> = (0..20_000).map(|v| (A, Some(v), 1)).collect();
    run.step(&[&rows]).await;
    assert_eq!(run.sink, sink(&[&[Some("19999"), Some("2")]]));
}

#[test]
fn a_nested_float_key_is_taken() {
    let backend = Arc::new(MemoryBackend::default());
    StreamRecomputeGroups::new(nested_float_key(spec(&backend, true, vec![max()])))
        .expect("an operator");
}

/// `spec` grouped by a column `struct<x: double>`.
fn nested_float_key(mut spec: StreamRecomputeSpec) -> StreamRecomputeSpec {
    let mut fields: Vec<Field> = schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    let inner = Field::new("x", ArrowType::Float64, true);
    fields[0] = Field::new("k", ArrowType::Struct(vec![inner].into()), true);
    spec.key_types = vec![DataType::from_arrow_field(&fields[0]).expect("a type")];
    spec.aggregate.input = Arc::new(Schema::new(fields));
    spec
}

#[tokio::test]
async fn a_step_that_does_not_fit_the_operator_is_refused() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamRecomputeGroups::new(spec(&backend, true, vec![max()])).expect("an operator");
    let mut local = op.local_state(&context(None)).await.expect("a task");
    let row = batch(&[(A, Some(1), 1)]);
    op.process(0, &row, &mut local)
        .expect_err("no epoch has started");
    op.emit(&epoch_start(1), &mut local)
        .await
        .expect("an epoch");
    let narrow = row.data().project(&[0]).expect("a column");
    op.process(0, &Batch::new(narrow), &mut local)
        .expect_err("columns are missing");
    op.emit(&barrier(2, BarrierKind::EpochOnly), &mut local)
        .await
        .expect_err("a barrier of another epoch");
}

#[test]
fn a_spec_that_does_not_fit_together_is_refused() {
    let backend = Arc::new(MemoryBackend::default());
    let refused = |change: &dyn Fn(&mut StreamRecomputeSpec), why: &str| {
        let mut changed = spec(&backend, true, vec![max()]);
        change(&mut changed);
        StreamRecomputeGroups::new(changed).expect_err(why);
    };
    StreamRecomputeGroups::new(spec(&backend, true, vec![max()])).expect("unchanged, it is taken");
    refused(&|s| s.key_types.clear(), "a grouping column without a type");
    refused(
        &|s| s.key_types = vec![parse_data_type("variant").expect("a type")],
        "a type that is never a key",
    );
    refused(
        &|s| s.aggregate.aggregates[0].args = vec![4],
        "an argument that is not there",
    );
    refused(
        &|s| s.aggregate.aggregates[0].mask = Some(4),
        "a filter that is not there",
    );
    refused(&|s| s.distinct.clear(), "a call without its DISTINCT flag");
    refused(
        &|s| {
            s.distinct = vec![true];
            s.aggregate.aggregates[0].mask = Some(3);
        },
        "a DISTINCT call under a filter",
    );
    refused(
        &|s| {
            let mut other = s.aggregate.aggregates[0].clone();
            other.args = vec![2];
            other.arg_type = ArrowType::Float64;
            s.aggregate.aggregates.push(other);
            s.distinct = vec![true; 2];
        },
        "DISTINCT calls over different columns",
    );
}

fn plan(group_by: Vec<usize>, distinct: bool, output: AggregateOutput) -> StreamAggregatePlan {
    StreamAggregatePlan {
        input: Box::new(PhysNode::Range(RangeNode {
            start: 0,
            end: 1,
            step: 1,
            num_slices: None,
            output: krishiv_plan::AttrId(0),
        })),
        operator_id: OperatorId(7),
        aggregate: AggregatePlan {
            group_by,
            aggregates: vec![max()],
            distinct: vec![distinct],
            output,
            unsorted_map_keys_from: None,
            unique_keys: false,
            sorted_key: None,
        },
        time: None,
    }
}

fn lower(plan: &StreamAggregatePlan) -> Result<StreamRecomputeSpec> {
    let eval = StreamAggregateEval {
        ansi: true,
        ..StreamAggregateEval::default()
    };
    let layout = test_layout(&recompute_state_names(plan, &schema())?);
    recompute_spec(
        plan,
        schema(),
        LateRetraction::WarnDrop,
        eval,
        Arc::new(MemoryBackend::default()),
        layout,
        None,
    )
}

#[test]
fn a_plan_node_becomes_the_spec_of_its_operator() {
    let spec = lower(&plan(vec![1, 0], false, AggregateOutput::Final)).expect("a spec");
    assert_eq!(spec.operator, StateOperatorId(7));
    assert_eq!(spec.key_types, [DataType::Long, DataType::String]);
    assert_eq!(spec.aggregate.group_by, [1, 0]);
    assert_eq!(spec.late, LateRetraction::WarnDrop);
    assert!(spec.aggregate.ansi && spec.restore.is_none());
    StreamRecomputeGroups::new(spec).expect("an operator");
}

#[test]
fn a_distinct_call_keeps_its_flag() {
    let spec = lower(&plan(vec![0], true, AggregateOutput::Final)).expect("a spec");
    assert_eq!(spec.distinct, [true]);
    StreamRecomputeGroups::new(spec).expect("an operator");
}

#[test]
fn a_plan_the_planner_must_not_make_is_refused() {
    assert!(lower(&plan(vec![0], false, AggregateOutput::Partial)).is_err());
    assert!(lower(&plan(vec![4], false, AggregateOutput::Final)).is_err());
}

const KEYS: [Option<&str>; 3] = [None, A, B];
const VALUES: [Option<i64>; 4] = [None, Some(3), Some(8), Some(15)];

/// The copies of each row, by key and value.
type Copies = [[i64; VALUES.len()]; KEYS.len()];

/// `every_aggregate`, or with `distinct` the calls of `distinct_spec`, over the rows of `copies`, the way the operator must have kept it.
fn full_group_by(copies: &Copies, keyed: bool, distinct: bool) -> Sink {
    let mut groups: BTreeMap<Option<&str>, Vec<Option<i64>>> = BTreeMap::new();
    if !keyed {
        groups.insert(None, Vec::new());
    }
    for (key, values) in KEYS.iter().zip(copies) {
        for (value, &count) in VALUES.iter().zip(values) {
            for _ in 0..count {
                let key = if keyed { *key } else { None };
                groups.entry(key).or_default().push(*value);
            }
        }
    }
    let row = |(key, rows): (Option<&str>, Vec<Option<i64>>)| {
        let values: Vec<i64> = rows.iter().copied().flatten().collect();
        let sum = values.iter().map(|&v| half(v)).sum::<f64>();
        let mut row = Vec::new();
        if keyed {
            row.push(key.map(str::to_owned));
        }
        row.extend([
            values.iter().min().map(ToString::to_string),
            values.iter().max().map(ToString::to_string),
            (!values.is_empty()).then(|| format!("{sum:?}")),
            Some(rows.len().to_string()),
            Some(values.iter().filter(|&&v| v > 10).count().to_string()),
        ]);
        if distinct {
            let values: std::collections::BTreeSet<i64> = values.into_iter().collect();
            row.push(Some(values.len().to_string()));
            row.push((!values.is_empty()).then(|| values.iter().sum::<i64>().to_string()));
        }
        (row, 1)
    };
    groups.into_iter().map(row).collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Whatever the epochs, barrier kinds and restarts, the sink holds the aggregate of the rows that are left.
    #[test]
    fn the_sink_holds_the_full_group_by(
        keyed in any::<bool>(),
        distinct in any::<bool>(),
        epochs in prop::collection::vec(
            (
                prop::collection::vec((0..KEYS.len(), 0..VALUES.len(), any::<bool>()), 0..12),
                0..3_u8,
            ),
            1..6,
        )
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
        runtime.block_on(async {
            let backend = Arc::new(MemoryBackend::default());
            let spec = if distinct {
                distinct_spec(&backend, keyed)
            } else {
                spec(&backend, keyed, every_aggregate())
            };
            let mut run = Run::new(spec.clone()).await;
            let mut copies: Copies = Copies::default();
            for (changes, kind) in epochs {
                // A row is retracted only when it is there.
                let changes: Vec<Change> = changes
                    .into_iter()
                    .map(|(key, value, insert)| {
                        let count = &mut copies[key][value];
                        let weight = if insert || *count == 0 { 1 } else { -1 };
                        *count += weight;
                        (KEYS[key], VALUES[value], weight)
                    })
                    .collect();
                let batches: Vec<&[Change]> = changes.chunks(5).collect();
                if kind == 0 {
                    run.step(&batches).await;
                } else {
                    let snapshots = run.checkpoint(&batches).await;
                    if kind == 2 {
                        run = run.restart(spec.clone(), snapshots).await;
                    }
                }
                assert_eq!(run.sink, full_group_by(&copies, keyed, distinct));
            }
        });
    }
}

/// A damaged input row or a damaged result of a group fails the epoch that reads it.
#[tokio::test]
async fn damaged_state_is_refused() {
    let class = krishiv_common::error::ErrorClass::KrishivIvmStateCorrupt;
    for keyed in [true, false] {
        crate::ivm_state::damage::refuses_damage(2, class, async |backend| {
            let mut run = Run::new(StreamRecomputeSpec {
                backend,
                ..spec(&Arc::default(), keyed, vec![max()])
            })
            .await;
            let kind = BarrierKind::Checkpoint;
            run.epoch(&[&[(A, Some(3), 1)]], kind).await?;
            run.epoch(&[&[(A, Some(8), 1)]], kind).await.map(drop)
        })
        .await;
    }
}
