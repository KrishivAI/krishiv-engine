// SPDX-License-Identifier: Apache-2.0
//! The incremental aggregate over barriers, checkpoints, restores and a full pool, and against a full `GROUP BY` of the
//! rows that are left.

use arrow_array::{Decimal128Array, Float64Array, StringArray};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType as ArrowType, Field, Schema};
use krishiv_common::error::ErrorClass;
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput, MomentRules};
use krishiv_exec::physical::{AggregatePlan, OperatorId, PhysNode, RangeNode, StreamAggregatePlan};
use krishiv_exec::rows::norm_key::MAX_STATE_KEY_BYTES;
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::MemoryBackend;
use krishiv_state::StateSnapshot;
use krishiv_types::parse_data_type;
use krishiv_types::stream::{EpochContext, TaskId, WatermarkView};
use proptest::prelude::*;

use super::lower::{inc_aggregate_spec, inc_aggregate_state_names};
use super::*;
use crate::aggregate::lower::StreamAggregateEval;
use crate::state_layout::{RestoreFrom, test_layout};

/// A change: its key, its value and its weight.
type Change = (Option<&'static str>, Option<i64>, i64);
/// The weight a sink holds for each output row.
type Sink = BTreeMap<Vec<Option<String>>, i64>;

/// `v / 2` as a decimal.
const DEC: ArrowType = ArrowType::Decimal128(10, 1);

/// `k`, `v`, `v / 2` as a double, `v > 10` and `v / 2` as a decimal.
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Utf8, true),
        Field::new("v", ArrowType::Int64, true),
        Field::new("half", ArrowType::Float64, true),
        Field::new("big", ArrowType::Boolean, true),
        Field::new("dec", DEC, true),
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
    let decimals: Decimal128Array = changes
        .iter()
        .map(|c| c.1.map(|v| i128::from(v) * 5))
        .collect();
    let decimals = decimals
        .with_precision_and_scale(10, 1)
        .expect("a decimal(10,1)");
    let columns: Vec<ArrayRef> = vec![
        Arc::new(keys),
        Arc::new(values),
        Arc::new(halves),
        Arc::new(big),
        Arc::new(decimals),
    ];
    let data = RecordBatch::try_new(schema(), columns).expect("a batch");
    let weights = Int64Array::from_iter_values(changes.iter().map(|c| c.2));
    Batch::with_weights(data, Weights::Column(weights)).expect("a delta")
}

fn sum() -> AggregateExpr {
    AggregateExpr::new(AggregateFunction::Sum, 1, ArrowType::Int64, "sum")
}

fn count() -> AggregateExpr {
    AggregateExpr::new(AggregateFunction::Count, 1, ArrowType::Int64, "count")
}

/// `sum(v), avg(dec), count(v), count(*), count(v) FILTER (WHERE big), sum(half), avg(half)`.
fn every_aggregate() -> Vec<AggregateExpr> {
    let mut filtered = count();
    filtered.mask = Some(3);
    vec![
        sum(),
        AggregateExpr::new(AggregateFunction::Avg, 4, DEC, "avg"),
        count(),
        AggregateExpr::count_star("c"),
        filtered,
        AggregateExpr::new(AggregateFunction::Sum, 2, ArrowType::Float64, "halves"),
        AggregateExpr::new(AggregateFunction::Avg, 2, ArrowType::Float64, "half"),
    ]
}

/// `aggregates`, by `k` or over all rows.
fn spec(
    backend: &Arc<MemoryBackend>,
    keyed: bool,
    aggregates: Vec<AggregateExpr>,
) -> StreamIncAggregateSpec {
    let key_types = if keyed {
        vec![DataType::String]
    } else {
        Vec::new()
    };
    // The distinct rows' states too, which `distinct_spec` uses.
    let distinct = [DataType::Long];
    let names = StreamIncAggregate::state_names(StateOperatorId(6), &key_types, Some(&distinct))
        .expect("the names");
    StreamIncAggregateSpec {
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
fn distinct_spec(backend: &Arc<MemoryBackend>, keyed: bool) -> StreamIncAggregateSpec {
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
    op: StreamIncAggregate,
    local: LocalState,
    epoch: u64,
    sink: Sink,
}

impl Run {
    async fn new(spec: StreamIncAggregateSpec) -> Self {
        let op = StreamIncAggregate::new(spec).expect("an operator");
        let local = op.local_state(&context(None)).await.expect("a task");
        Self {
            op,
            local,
            epoch: 0,
            sink: Sink::new(),
        }
    }

    /// The same query, started again from `restore`.
    async fn restart(self, spec: StreamIncAggregateSpec, restore: Vec<StateSnapshot>) -> Self {
        Self {
            epoch: self.epoch,
            sink: self.sink,
            ..Self::new(StreamIncAggregateSpec {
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
async fn a_retracted_row_is_subtracted() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, every_aggregate())).await;
    let emitted = run
        .step(&[
            &[(A, Some(1), 1), (A, Some(20), 1), (A, None, 1)],
            &[(A, Some(5), 1), (B, Some(4), 1)],
        ])
        .await;
    assert_eq!(emitted, 2, "one new row a group");
    let b = [
        B,
        Some("4"),
        Some("2.00000"),
        Some("1"),
        Some("1"),
        Some("0"),
        Some("2.0"),
        Some("2.0"),
    ];
    let a = [
        A,
        Some("26"),
        Some("4.33333"),
        Some("3"),
        Some("4"),
        Some("1"),
        Some("13.0"),
        Some("4.333333333333333"),
    ];
    assert_eq!(run.sink, sink(&[&a, &b]));
    let emitted = run.step(&[&[(A, Some(1), -1)], &[(A, Some(20), -1)]]).await;
    assert_eq!(
        emitted, 2,
        "the old row and the new one of `a`, none of `b`"
    );
    let a = [
        A,
        Some("5"),
        Some("2.50000"),
        Some("1"),
        Some("2"),
        Some("0"),
        Some("2.5"),
        Some("2.5"),
    ];
    assert_eq!(run.sink, sink(&[&a, &b]));
}

#[tokio::test]
async fn an_unchanged_row_is_not_emitted() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![sum(), count()])).await;
    run.step(&[&[(A, Some(1), 1)]]).await;
    assert_eq!(run.step(&[&[(A, Some(9), 1), (A, Some(9), -1)]]).await, 0);
    assert_eq!(run.step(&[&[(A, None, 1)]]).await, 0);
    // The row that changed nothing was counted all the same: it keeps the group.
    assert_eq!(run.step(&[&[(A, Some(1), -1)]]).await, 2);
    assert_eq!(run.sink, sink(&[&[A, None, Some("0")]]));
    assert_eq!(run.step(&[&[(A, None, -1)]]).await, 1);
    assert_eq!(run.sink, Sink::new());
}

#[tokio::test]
async fn an_emptied_group_is_retracted_and_may_come_back() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![sum()])).await;
    run.step(&[&[(A, Some(1), 2), (None, Some(3), 1)]]).await;
    assert_eq!(
        run.sink,
        sink(&[&[A, Some("2")], &[None, Some("3")]]),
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
    let empty = sink(&[&[None, None, Some("0"), Some("0"), Some("0"), None, None]]);
    let mut run = Run::new(all()).await;
    assert_eq!(run.step(&[]).await, 1);
    assert_eq!(run.sink, empty, "before any input");
    assert_eq!(run.step(&[]).await, 0, "once");
    run.step(&[&[(A, Some(12), 1), (B, Some(2), 1)]]).await;
    assert_eq!(
        run.sink,
        sink(&[&[
            Some("14"),
            Some("3.50000"),
            Some("2"),
            Some("2"),
            Some("1"),
            Some("7.0"),
            Some("3.5")
        ]])
    );
    let snapshots = run
        .checkpoint(&[&[(A, Some(12), -1), (B, Some(2), -1)]])
        .await;
    assert_eq!(run.sink, empty, "after the last row left");
    let mut run = run.restart(all(), snapshots).await;
    assert_eq!(run.step(&[]).await, 0, "a restored task has sent its row");
    assert_eq!(run.sink, empty);
}

/// The same with `DISTINCT` calls, whose own state has nothing to say about the row before any input.
#[tokio::test]
async fn a_global_aggregate_of_distinct_values_always_has_one_row() {
    let backend = Arc::new(MemoryBackend::default());
    let all = || distinct_spec(&backend, false);
    let (zero, two) = (Some("0"), Some("2"));
    let empty = sink(&[&[None, None, zero, zero, zero, None, None, zero, None]]);
    let mut run = Run::new(all()).await;
    let snapshots = run.checkpoint(&[]).await;
    assert_eq!(run.sink, empty, "before any input");
    let mut run = run.restart(all(), snapshots).await;
    assert_eq!(run.step(&[]).await, 0, "a restored task has sent its row");
    run.step(&[&[(A, Some(12), 1), (B, Some(12), 1), (B, Some(2), 1)]])
        .await;
    let (sum, avg) = (Some("26"), Some("4.33333"));
    let (halves, half) = (Some("13.0"), Some("4.333333333333333"));
    let three = Some("3");
    let row = [sum, avg, three, three, two, halves, half, two, Some("14")];
    assert_eq!(run.sink, sink(&[&row]));
    run.step(&[&[(A, Some(12), -1), (B, Some(12), -1), (B, Some(2), -1)]])
        .await;
    assert_eq!(run.sink, empty, "after the last row left");
}

/// A `sum` whose rows pass the `bigint` range one way while the total is in it: an order of the rows would fail in
/// Spark's ANSI mode, so the group is counted.
#[tokio::test]
async fn a_sum_that_an_order_of_the_rows_would_overflow_is_counted() {
    let backend = Arc::new(MemoryBackend::default());
    let mut ansi = spec(&backend, true, vec![sum()]);
    ansi.aggregate.ansi = true;
    let mut run = Run::new(ansi).await;
    let guarded = |run: &mut Run| run.op.range_guard_groups(&mut run.local).expect("the task");
    run.step(&[&[(A, Some(i64::MAX), 1)]]).await;
    assert_eq!(guarded(&mut run), 0);
    run.step(&[&[(A, Some(1), 1), (A, Some(-1), 1)]]).await;
    assert_eq!(guarded(&mut run), 1);
    let max = i64::MAX.to_string();
    assert_eq!(run.sink, sink(&[&[A, Some(max.as_str())]]));
    run.epoch(&[&[(A, Some(-1), -1)]], BarrierKind::EpochOnly)
        .await
        .expect_err("the total is beyond a bigint");
}

/// The mean of integers is their exact sum over the count, also after a restore. Past 2^53 Spark's own answer depends on
/// the order of the rows, so the group is counted until the rows that took it there are gone.
#[tokio::test]
async fn the_mean_of_integers_is_exact_and_counted_past_2_53() {
    let backend = Arc::new(MemoryBackend::default());
    let mean = AggregateExpr::new(AggregateFunction::Avg, 1, ArrowType::Int64, "mean");
    let spec = spec(&backend, true, vec![mean]);
    let mut run = Run::new(spec.clone()).await;
    let guarded = |run: &mut Run| run.op.range_guard_groups(&mut run.local).expect("the task");
    let snapshots = run
        .checkpoint(&[&[
            (A, Some(1), 1),
            (A, Some(20), 1),
            (A, Some(5), 1),
            (B, None, 1),
        ]])
        .await;
    assert_eq!(
        run.sink,
        sink(&[&[A, Some("8.666666666666666")], &[B, None]])
    );
    let mut run = run.restart(spec, snapshots).await;
    run.step(&[&[(A, Some(20), -1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("3.0")], &[B, None]]));
    assert_eq!(guarded(&mut run), 0);
    let big = 1_i64 << 53;
    run.step(&[&[(A, Some(big), 1)]]).await;
    assert_eq!(guarded(&mut run), 1);
    run.step(&[&[(A, Some(big), -1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("3.0")], &[B, None]]));
}

/// Spark converts each integer to `double` before it adds it, so 2^53 + 1 and -2^53 have the mean 0.
#[tokio::test]
async fn the_mean_of_integers_adds_doubles() {
    let backend = Arc::new(MemoryBackend::default());
    let mean = AggregateExpr::new(AggregateFunction::Avg, 1, ArrowType::Int64, "mean");
    let mut run = Run::new(spec(&backend, true, vec![mean])).await;
    let big = 1_i64 << 53;
    run.step(&[&[(A, Some(big + 1), 1), (A, Some(-big), 1), (A, Some(3), 1)]])
        .await;
    assert_eq!(run.sink, sink(&[&[A, Some("1.0")]]));
    run.step(&[&[(A, Some(3), -1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("0.0")]]));
}

/// Without ANSI the sum wraps, and is right again once the rows that took it out of range are gone.
#[tokio::test]
async fn a_wrapped_sum_comes_back_into_range() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![sum()])).await;
    run.step(&[&[(A, Some(i64::MAX), 1), (A, Some(1), 1)]])
        .await;
    let min = i64::MIN.to_string();
    assert_eq!(run.sink, sink(&[&[A, Some(min.as_str())]]));
    run.step(&[&[(A, Some(i64::MAX), -1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("1")]]));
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
async fn equal_keys_that_are_not_identical_are_one_group() {
    let backend = Arc::new(MemoryBackend::default());
    let lcase = vec![parse_data_type("string collate utf8_lcase").expect("a type")];
    let names =
        StreamIncAggregate::state_names(StateOperatorId(6), &lcase, None).expect("the names");
    assert_eq!(names.len(), 2, "the groups, and the keys sent");
    let collated = || StreamIncAggregateSpec {
        key_types: lcase.clone(),
        layout: test_layout(&names),
        ..spec(&backend, true, vec![sum()])
    };
    let mut run = Run::new(collated()).await;
    let upper = Some("A");
    run.step(&[&[(A, Some(1), 1)]]).await;
    let snapshots = run.checkpoint(&[&[(upper, Some(2), 1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("3")]]), "the key sent is kept");
    let mut run = run.restart(collated(), snapshots).await;
    run.step(&[&[(A, Some(1), -1)]]).await;
    assert_eq!(
        run.sink,
        sink(&[&[upper, Some("2")]]),
        "until no row has it"
    );
}

/// A value under two spellings of one key is one `DISTINCT` value of one group until its last row leaves.
#[tokio::test]
async fn a_distinct_value_is_counted_once_over_the_spellings_of_its_key() {
    let backend = Arc::new(MemoryBackend::default());
    let key = parse_data_type("string collate utf8_lcase").expect("a type");
    // As a plan has it: the collation is in the input's field too, where the distinct values read it.
    let mut fields: Vec<Field> = schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields[0] = key.to_arrow_field("k", true);
    let input = Arc::new(Schema::new(fields));
    let collated = || {
        let mut spec = counted(&backend);
        spec.aggregate.input = Arc::clone(&input);
        spec.key_types = vec![key.clone()];
        let distinct = [DataType::Long];
        let names =
            StreamIncAggregate::state_names(spec.operator, &spec.key_types, Some(&distinct))
                .expect("the names");
        assert_eq!(
            names.len(),
            4,
            "the groups, the keys sent and the distinct rows' two"
        );
        spec.layout = test_layout(&names);
        spec
    };
    let (upper, one, two) = (Some("A"), Some("1"), Some("2"));
    let mut run = Run::new(collated()).await;
    run.step(&[&[(A, Some(5), 1)]]).await;
    let snapshots = run.checkpoint(&[&[(upper, Some(5), 1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, one, two]]));
    let mut run = run.restart(collated(), snapshots).await;
    run.step(&[&[(A, Some(5), -1)]]).await;
    assert_eq!(run.sink, sink(&[&[upper, one, one]]));
    run.step(&[&[(upper, Some(5), -1)]]).await;
    assert_eq!(run.sink, Sink::new());
}

#[tokio::test]
async fn a_retraction_may_come_before_its_insertion_in_one_epoch() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![sum()])).await;
    let emitted = run
        .step(&[&[(A, Some(1), -1)], &[(A, Some(1), 1), (B, Some(2), 1)]])
        .await;
    assert_eq!(emitted, 1);
    assert_eq!(run.sink, sink(&[&[B, Some("2")]]));
}

/// The totals cannot tell which row was never there, so no policy can drop it.
#[tokio::test]
async fn a_late_retraction_is_an_error_under_every_policy() {
    for late in [LateRetraction::Error, LateRetraction::WarnDrop] {
        let backend = Arc::new(MemoryBackend::default());
        let mut run = Run::new(StreamIncAggregateSpec {
            late,
            ..spec(&backend, true, vec![sum()])
        })
        .await;
        let error = run
            .epoch(&[&[(A, Some(1), -1)]], BarrierKind::EpochOnly)
            .await
            .expect_err("nothing to retract");
        assert!(
            error.to_string().contains("KRISHIV_IVM_LATE_RETRACTION"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn a_restored_task_goes_on_from_the_committed_totals() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![sum()])).await;
    // The first epoch has no checkpoint of its own: the next one commits its writes.
    run.step(&[&[(A, Some(1), 1), (A, Some(3), 1)]]).await;
    let snapshots = run.checkpoint(&[&[(B, Some(1), 1)]]).await;

    let mut run = run
        .restart(spec(&backend, true, vec![sum()]), snapshots)
        .await;
    assert_eq!(run.step(&[&[(A, Some(3), -1)]]).await, 2);
    assert_eq!(run.sink, sink(&[&[A, Some("1")], &[B, Some("1")]]));
}

#[tokio::test]
async fn a_full_pool_asks_for_memory() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamIncAggregate::new(spec(&backend, true, vec![sum()])).expect("an operator");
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
        let op = StreamIncAggregate::new(spec(&backend, true, vec![sum()])).expect("an operator");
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

/// Weights that leave 64 bits on the way to a net change that fits are no overflow.
#[tokio::test]
async fn large_weights_that_cancel_in_one_epoch_are_no_overflow() {
    const MAX: i64 = i64::MAX;
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![count()])).await;
    let up = [(A, Some(1), MAX), (A, Some(1), MAX), (A, Some(1), 1)];
    let down = [(A, Some(1), -MAX), (A, Some(1), -MAX)];
    run.step(&[&up, &down]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("1")]]));
}

/// A grouping key the state store cannot hold fails with the class that says so, before anything is written.
#[tokio::test]
async fn a_key_longer_than_the_store_takes_is_refused() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, true, vec![sum()])).await;
    let long: &'static str = "x".repeat(MAX_STATE_KEY_BYTES).leak();
    let error = run
        .epoch(&[&[(Some(long), Some(1), 1)]], BarrierKind::EpochOnly)
        .await
        .expect_err("the key is too long");
    assert_eq!(error.error_class(), ErrorClass::KrishivIvmStateKeyTooLarge);
}

/// The output schema of a float inside a grouping column is that of the plan, not of the normalized key.
/// `count(DISTINCT v), count(*)` by `k`.
fn counted(backend: &Arc<MemoryBackend>) -> StreamIncAggregateSpec {
    let mut spec = spec(backend, true, vec![count(), AggregateExpr::count_star("c")]);
    spec.distinct = vec![true, false];
    spec
}

#[tokio::test]
async fn a_distinct_value_counts_until_its_last_row_leaves() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(counted(&backend)).await;
    run.step(&[&[(A, Some(1), 2), (A, Some(2), 1)], &[(A, None, 1)]])
        .await;
    assert_eq!(run.sink, sink(&[&[A, Some("2"), Some("4")]]));
    let snapshots = run.checkpoint(&[&[(A, Some(1), -1)]]).await;
    assert_eq!(run.sink, sink(&[&[A, Some("2"), Some("3")]]));
    let mut run = run.restart(counted(&backend), snapshots).await;
    run.step(&[&[(A, Some(1), -1), (B, Some(1), 1)]]).await;
    assert_eq!(
        run.sink,
        sink(&[&[A, Some("1"), Some("2")], &[B, Some("1"), Some("1")]])
    );
    run.step(&[&[(A, Some(2), -1), (A, None, -1)]]).await;
    assert_eq!(run.sink, sink(&[&[B, Some("1"), Some("1")]]));
}

#[tokio::test]
async fn a_late_distinct_value_is_an_error_under_every_policy() {
    for late in [
        LateRetraction::Error,
        LateRetraction::FullRefresh,
        LateRetraction::WarnDrop,
    ] {
        let backend = Arc::new(MemoryBackend::default());
        let mut run = Run::new(StreamIncAggregateSpec {
            late,
            ..counted(&backend)
        })
        .await;
        run.step(&[&[(A, Some(1), 2)]]).await;
        // The group has the rows, but none with this value.
        run.epoch(&[&[(A, Some(2), -1)]], BarrierKind::EpochOnly)
            .await
            .expect_err("a row that was never there");
    }
}

/// A pool of every size between too small and large enough: wherever the memory ends, before, in or after the
/// distinct rows' own step, the same barrier may be asked again and the epoch is folded once.
#[tokio::test]
async fn a_distinct_epoch_that_ran_out_of_memory_is_folded_once() {
    let rows: Vec<Change> = (0..200).map(|v| (A, Some(v % 50), 1)).collect();
    let mut refused_barriers = 0;
    let mut passed = 0;
    for limit in (16..=512).step_by(8).map(|kib| kib * 1024) {
        let backend = Arc::new(MemoryBackend::default());
        let op = StreamIncAggregate::new(counted(&backend)).expect("an operator");
        let ctx = context(Some(limit));
        let mut local = op.local_state(&ctx).await.expect("a task");
        op.emit(&epoch_start(1), &mut local)
            .await
            .expect("an epoch");
        let taken = op.process(0, &batch(&rows), &mut local).expect("a step");
        if matches!(taken, OperatorOutput::NeedMemory { .. }) {
            let task = task_of(&mut local).expect("the task");
            assert!(task.pending.is_empty() && task.memory.size() == 0);
            continue;
        }
        let barrier = barrier(1, BarrierKind::EpochOnly);
        let mut counted = None;
        // A refusal is repeated without more memory: it must not change what the next try sees.
        for _ in 0..3 {
            match op.emit(&barrier, &mut local).await.expect("a step") {
                EmitStep::NeedMemory { .. } => refused_barriers += 1,
                EmitStep::Batch(output) => {
                    let values = output
                        .data()
                        .column(1)
                        .as_primitive::<arrow_array::types::Int64Type>();
                    assert!(counted.replace(values.value(0)).is_none(), "one row");
                }
                EmitStep::Done(_) => break,
                other @ EmitStep::Continue => panic!("unexpected step {other:?}"),
            }
        }
        if let Some(counted) = counted {
            assert_eq!(counted, 50);
            passed += 1;
        }
    }
    assert!(
        refused_barriers > 0 && passed > 0,
        "{refused_barriers} {passed}"
    );
}

#[test]
fn a_nested_float_key_is_taken() {
    let backend = Arc::new(MemoryBackend::default());
    let mut spec = spec(&backend, true, vec![sum()]);
    let mut fields: Vec<Field> = schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    let inner = Field::new("x", ArrowType::Float64, true);
    fields[0] = Field::new("k", ArrowType::Struct(vec![inner].into()), true);
    spec.key_types = vec![DataType::from_arrow_field(&fields[0]).expect("a type")];
    spec.aggregate.input = Arc::new(Schema::new(fields));
    StreamIncAggregate::new(spec).expect("an operator");
}

#[tokio::test]
async fn a_step_that_does_not_fit_the_operator_is_refused() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamIncAggregate::new(spec(&backend, true, vec![sum()])).expect("an operator");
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
    let refused = |change: &dyn Fn(&mut StreamIncAggregateSpec), why: &str| {
        let mut changed = spec(&backend, true, vec![sum()]);
        change(&mut changed);
        StreamIncAggregate::new(changed).expect_err(why);
    };
    StreamIncAggregate::new(spec(&backend, true, vec![sum()])).expect("unchanged, it is taken");
    refused(&|s| s.key_types.clear(), "a grouping column without a type");
    refused(
        &|s| s.key_types = vec![parse_data_type("variant").expect("a type")],
        "a type that is never a key",
    );
    refused(
        &|s| s.aggregate.aggregates[0].args = vec![5],
        "an argument that is not there",
    );
    refused(
        &|s| s.aggregate.aggregates[0].mask = Some(5),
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
    let half = |function| AggregateExpr::new(function, 2, ArrowType::Float64, "half");
    for function in [AggregateFunction::Min, AggregateFunction::Max] {
        refused(
            &|s| s.aggregate.aggregates = vec![half(function.clone())],
            "an aggregate that cannot take a row out",
        );
    }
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
            aggregates: vec![sum()],
            distinct: vec![distinct],
            output,
            unsorted_map_keys_from: None,
            unique_keys: false,
            sorted_key: None,
        },
        time: None,
    }
}

fn lower(plan: &StreamAggregatePlan) -> Result<StreamIncAggregateSpec> {
    let eval = StreamAggregateEval {
        ansi: true,
        ..StreamAggregateEval::default()
    };
    let layout = test_layout(&inc_aggregate_state_names(plan, &schema())?);
    inc_aggregate_spec(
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
    StreamIncAggregate::new(spec).expect("an operator");
}

#[test]
fn a_distinct_call_keeps_its_flag() {
    let spec = lower(&plan(vec![0], true, AggregateOutput::Final)).expect("a spec");
    assert_eq!(spec.distinct, [true]);
    StreamIncAggregate::new(spec).expect("an operator");
}

#[test]
fn a_plan_the_planner_must_not_make_is_refused() {
    assert!(lower(&plan(vec![0], false, AggregateOutput::Partial)).is_err());
    assert!(lower(&plan(vec![5], false, AggregateOutput::Final)).is_err());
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
        let sum = values.iter().sum::<i64>();
        let present = i64::try_from(values.len()).expect("a count");
        // The average of `v / 2` at scale 5, rounded half up; no value is negative.
        let average = || (sum * 100_000 + present) / (2 * present);
        let mut row = Vec::new();
        if keyed {
            row.push(key.map(str::to_owned));
        }
        row.extend([
            (present > 0).then(|| sum.to_string()),
            (present > 0).then(|| format!("{}.{:05}", average() / 100_000, average() % 100_000)),
            Some(present.to_string()),
            Some(rows.len().to_string()),
            Some(values.iter().filter(|&&v| v > 10).count().to_string()),
            (present > 0).then(|| format!("{:?}", half(sum))),
            (present > 0).then(|| {
                let count = f64::from(i32::try_from(present).expect("a small count"));
                format!("{:?}", half(sum) / count)
            }),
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

/// A damaged group, spelling of a collated key or count of a DISTINCT value fails the epoch that reads it.
#[tokio::test]
async fn damaged_state_is_refused() {
    let class = krishiv_common::error::ErrorClass::KrishivIvmStateCorrupt;
    // Only the states these two have: `spec` adds those of the distinct rows.
    let plain = |key_types: Vec<DataType>| {
        let names = StreamIncAggregate::state_names(StateOperatorId(6), &key_types, None);
        StreamIncAggregateSpec {
            layout: test_layout(&names.expect("the names")),
            ..spec(&Arc::default(), !key_types.is_empty(), vec![sum()])
        }
    };
    let global = || plain(Vec::new());
    let collated = || {
        let key_types = vec![parse_data_type("string collate utf8_lcase").expect("a type")];
        StreamIncAggregateSpec {
            key_types: key_types.clone(),
            ..plain(key_types)
        }
    };
    let distinct = || distinct_spec(&Arc::default(), true);
    let cases: [(usize, &dyn Fn() -> StreamIncAggregateSpec); 3] =
        [(1, &global), (2, &collated), (3, &distinct)];
    for (states, of) in cases {
        crate::ivm_state::damage::refuses_damage(states, class, async |backend| {
            let mut run = Run::new(StreamIncAggregateSpec { backend, ..of() }).await;
            let kind = BarrierKind::Checkpoint;
            run.epoch(&[&[(A, Some(3), 2)]], kind).await?;
            run.epoch(&[&[(A, Some(3), -1)]], kind).await.map(drop)
        })
        .await;
    }
}
