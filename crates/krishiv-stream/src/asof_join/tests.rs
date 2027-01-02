// SPDX-License-Identifier: Apache-2.0
//! The as-of join over barriers, checkpoints, restores and a full pool, and against a full join of the inputs.

use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::{BooleanArray, RecordBatch, StringArray};
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::{MemoryBackend, StateBackend, StateOperatorId, StateSnapshot};
use krishiv_types::stream::{EpochContext, EpochId, QueryId, TaskId, WatermarkView};
use proptest::prelude::*;

use super::*;
use crate::delta_join::DeltaJoinSide;
use crate::ivm_state::concat;
use crate::state_layout::{RestoreFrom, test_layout};

type Text = Option<&'static str>;
/// A change of one input: its key, its as-of value, its payload and its weight.
type Change = (Text, Text, Text, i64);
/// The changes of one batch and the input they belong to.
type Input<'a> = (u32, &'a [Change]);
/// The weight a sink holds for each joined row.
type Sink = BTreeMap<Vec<Option<String>>, i64>;

/// Keeps the pairs whose left payload (column 2) is less than the right one (column 5).
#[derive(Debug)]
struct PayloadLess;

impl Predicate for PayloadLess {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let left = batch.column(2).as_string::<i32>();
        let right = batch.column(5).as_string::<i32>();
        Ok((left.iter().zip(right.iter()))
            .map(|(l, r)| Some(l? < r?))
            .collect())
    }
}

/// Fails on a pair of the payloads 1 and 2, as an ANSI expression does on a row it cannot compute.
#[derive(Debug)]
struct FailsOnOneAndTwo;

impl Predicate for FailsOnOneAndTwo {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let left = batch.column(2).as_string::<i32>();
        let right = batch.column(5).as_string::<i32>();
        if left.iter().zip(right.iter()).any(|pair| pair == (ONE, TWO)) {
            return Err(internal("the condition ran on a pair it must not see"));
        }
        Ok(vec![true; batch.num_rows()].into())
    }
}

fn strings(names: &[&str]) -> SchemaRef {
    let field = |name: &&str| Field::new(*name, arrow_schema::DataType::Utf8, true);
    Arc::new(Schema::new(names.iter().map(field).collect::<Vec<_>>()))
}

/// How the rows of the two inputs match.
#[derive(Debug, Clone, Copy)]
struct On {
    forward: bool,
    allow_exact: bool,
    left_outer: bool,
    /// Whether the left payload must be less than the right one.
    residual: bool,
}

/// The greatest right value at or before the left one, and NULLs without one.
const BACKWARD: On = On {
    forward: false,
    allow_exact: true,
    left_outer: true,
    residual: false,
};

/// A join of two inputs `(k, v, p)` on `k` and as of `v`, whose tied right rows are in the order of `p`.
fn spec(backend: &Arc<MemoryBackend>, on: On) -> StreamAsOfJoinSpec {
    let side = DeltaJoinSide {
        schema: strings(&["k", "v", "p"]),
        keys: vec![0],
        projection: vec![0, 1, 2],
    };
    let string = [DataType::String];
    let names = StreamAsOfJoin::state_names(
        StateOperatorId(5),
        &string,
        &DataType::String,
        &string,
        AsOfOptions {
            forward: on.forward,
            allow_exact: on.allow_exact,
            left_outer: on.left_outer,
            conditional: on.residual,
        },
    );
    StreamAsOfJoinSpec {
        join: StreamDeltaJoinSpec {
            operator: StateOperatorId(5),
            inputs: vec![side; 2],
            null_safe: vec![false],
            residual: (on.residual).then(|| Arc::new(PayloadLess) as Arc<dyn Predicate>),
            schema: strings(&["k", "v", "p"].repeat(2)),
            late: LateRetraction::Error,
            backend: Arc::clone(backend) as Arc<dyn StateBackend>,
            layout: test_layout(&names.expect("the names")),
            restore: None,
        },
        left_value: 1,
        right_value: 1,
        ties: vec![2],
        forward: on.forward,
        allow_exact: on.allow_exact,
        left_outer: on.left_outer,
    }
}

fn batch(changes: &[Change]) -> Batch {
    let keys: StringArray = changes.iter().map(|c| c.0).collect();
    let values: StringArray = changes.iter().map(|c| c.1).collect();
    let payloads: StringArray = changes.iter().map(|c| c.2).collect();
    let data = RecordBatch::try_new(
        strings(&["k", "v", "p"]),
        vec![Arc::new(keys), Arc::new(values), Arc::new(payloads)],
    )
    .expect("a batch");
    let weights = Int64Array::from_iter_values(changes.iter().map(|c| c.3));
    Batch::with_weights(data, Weights::Column(weights)).expect("a delta")
}

fn context(memory: Option<usize>) -> StreamTaskContext {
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

/// One task of the operator, driven epoch by epoch.
struct Run {
    op: StreamAsOfJoin,
    local: LocalState,
    epoch: u64,
    sink: Sink,
}

impl Run {
    async fn new(spec: StreamAsOfJoinSpec) -> Self {
        let op = StreamAsOfJoin::new(spec).expect("an operator");
        let local = op.local_state(&context(None)).await.expect("a task");
        Self {
            op,
            local,
            epoch: 0,
            sink: Sink::new(),
        }
    }

    /// The same query, started again from `restore`.
    async fn restart(self, mut spec: StreamAsOfJoinSpec, restore: Vec<StateSnapshot>) -> Self {
        spec.join.restore = RestoreFrom::for_tests(&restore);
        Self {
            epoch: self.epoch,
            sink: self.sink,
            ..Self::new(spec).await
        }
    }

    /// Runs one epoch, adds its output to the sink and returns any snapshots.
    async fn epoch(
        &mut self,
        batches: &[Input<'_>],
        kind: BarrierKind,
    ) -> Result<Vec<StateSnapshot>> {
        self.epoch += 1;
        self.op
            .emit(&epoch_start(self.epoch), &mut self.local)
            .await?;
        for (input, changes) in batches {
            let step = self.op.process(*input, &batch(changes), &mut self.local)?;
            assert!(
                matches!(step, OperatorOutput::NeedMoreInput(None)),
                "{step:?}"
            );
        }
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(self.epoch),
            kind,
        });
        loop {
            match self.op.emit(&barrier, &mut self.local).await? {
                EmitStep::Batch(output) => {
                    let width = output.data().num_columns();
                    let (columns, weights) = concat(&[output], width)?;
                    for (row, weight) in weights.into_iter().enumerate() {
                        let value = |column: &ArrayRef| {
                            let valid = column.is_valid(row);
                            valid.then(|| column.as_string::<i32>().value(row).to_owned())
                        };
                        *self
                            .sink
                            .entry(columns.iter().map(value).collect())
                            .or_default() += weight;
                    }
                }
                EmitStep::Done(snapshots) => {
                    self.sink.retain(|_, weight| *weight != 0);
                    return Ok(snapshots.unwrap_or_default());
                }
                other => return Err(internal(format!("unexpected step {other:?}"))),
            }
        }
    }

    /// An epoch without a checkpoint that must pass.
    async fn step(&mut self, batches: &[Input<'_>]) {
        let snapshots = self
            .epoch(batches, BarrierKind::EpochOnly)
            .await
            .expect("an epoch");
        assert!(snapshots.is_empty(), "no checkpoint, no snapshot");
    }
}

/// A sink with `rows`.
fn sink(rows: &[(&[Text], i64)]) -> Sink {
    rows.iter()
        .map(|(row, weight)| (row.iter().map(|v| v.map(str::to_owned)).collect(), *weight))
        .collect()
}

const A: Text = Some("a");
const B: Text = Some("b");
const ONE: Text = Some("1");
const TWO: Text = Some("2");
const THREE: Text = Some("3");

/// Every way to match.
fn conditions() -> Vec<On> {
    (0..16_u8)
        .map(|bits| On {
            forward: bits & 1 != 0,
            allow_exact: bits & 2 != 0,
            left_outer: bits & 4 != 0,
            residual: bits & 8 != 0,
        })
        .collect()
}

#[tokio::test]
async fn a_left_row_follows_its_nearest_right_row() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, BACKWARD)).await;
    run.step(&[(0, &[(A, THREE, ONE, 2)])]).await;
    let padded = sink(&[(&[A, THREE, ONE, None, None, None], 2)]);
    assert_eq!(run.sink, padded);
    run.step(&[(1, &[(A, ONE, ONE, 1), (B, TWO, ONE, 1)])])
        .await;
    let first = sink(&[(&[A, THREE, ONE, A, ONE, ONE], 2)]);
    assert_eq!(run.sink, first);
    // A nearer row takes the place, once however many copies it has, and gives it back.
    run.step(&[(1, &[(A, TWO, ONE, 3)])]).await;
    assert_eq!(run.sink, sink(&[(&[A, THREE, ONE, A, TWO, ONE], 2)]));
    run.step(&[(1, &[(A, TWO, ONE, -3)])]).await;
    assert_eq!(run.sink, first);
    run.step(&[(1, &[(A, ONE, ONE, -1)])]).await;
    assert_eq!(run.sink, padded);
}

/// Of the right rows with the nearest value, a backward match is the last by the ties and a forward one the first.
#[tokio::test]
async fn the_ties_decide_between_right_rows_of_one_value() {
    for (forward, best, next) in [(false, THREE, TWO), (true, ONE, TWO)] {
        let backend = Arc::new(MemoryBackend::default());
        let on = On {
            forward,
            ..BACKWARD
        };
        let mut run = Run::new(spec(&backend, on)).await;
        let tied = [(A, ONE, TWO, 1), (A, ONE, THREE, 1), (A, ONE, ONE, 1)];
        run.step(&[(0, &[(A, ONE, B, 1)]), (1, &tied)]).await;
        assert_eq!(run.sink, sink(&[(&[A, ONE, B, A, ONE, best], 1)]));
        run.step(&[(1, &[(A, ONE, best, -1)])]).await;
        assert_eq!(run.sink, sink(&[(&[A, ONE, B, A, ONE, next], 1)]));
    }
}

#[tokio::test]
async fn a_null_key_or_value_has_no_match() {
    let backend = Arc::new(MemoryBackend::default());
    let rows = [(None, ONE, ONE, 1), (A, None, ONE, 1)];
    let mut run = Run::new(spec(&backend, BACKWARD)).await;
    run.step(&[(0, &rows), (1, &rows)]).await;
    let padded = sink(&[
        (&[None, ONE, ONE, None, None, None], 1),
        (&[A, None, ONE, None, None, None], 1),
    ]);
    assert_eq!(run.sink, padded);
    let inner = On {
        left_outer: false,
        ..BACKWARD
    };
    let mut run = Run::new(spec(&backend, inner)).await;
    run.step(&[(0, &rows), (1, &rows)]).await;
    assert_eq!(run.sink, Sink::new());
}

/// Neither a pair no snapshot has nor a row farther than the match: an expression that raises on one of them would
/// fail a refresh where the query runs.
#[tokio::test]
async fn the_residual_condition_sees_only_the_pairs_up_to_the_match() {
    let backend = Arc::new(MemoryBackend::default());
    let mut spec = spec(&backend, BACKWARD);
    spec.join.residual = Some(Arc::new(FailsOnOneAndTwo));
    let mut run = Run::new(spec).await;
    // The left row arrives as the right one leaves, and the other way round.
    run.step(&[(1, &[(A, ONE, TWO, 1)])]).await;
    run.step(&[(0, &[(A, THREE, ONE, 1)]), (1, &[(A, ONE, TWO, -1)])])
        .await;
    let padded = sink(&[(&[A, THREE, ONE, None, None, None], 1)]);
    assert_eq!(run.sink, padded);
    run.step(&[(0, &[(A, THREE, ONE, -1)]), (1, &[(A, ONE, TWO, 1)])])
        .await;
    assert_eq!(run.sink, Sink::new());
    // The nearer row matches, so the farther one is not looked at.
    run.step(&[(0, &[(A, THREE, ONE, 1)]), (1, &[(A, TWO, THREE, 1)])])
        .await;
    assert_eq!(run.sink, sink(&[(&[A, THREE, ONE, A, TWO, THREE], 1)]));
}

#[tokio::test]
async fn a_restored_task_knows_both_inputs() {
    let backend = Arc::new(MemoryBackend::default());
    let spec = spec(&backend, BACKWARD);
    let mut run = Run::new(spec.clone()).await;
    let rows: [Input<'_>; 2] = [
        (0, &[(A, THREE, ONE, 1)]),
        (1, &[(A, ONE, ONE, 1), (A, TWO, ONE, 1)]),
    ];
    let snapshots = run
        .epoch(&rows, BarrierKind::Checkpoint)
        .await
        .expect("a checkpoint");
    assert_eq!(snapshots.len(), 1, "one state instance");

    let mut run = run.restart(spec, snapshots).await;
    run.step(&[(1, &[(A, TWO, ONE, -1)])]).await;
    assert_eq!(run.sink, sink(&[(&[A, THREE, ONE, A, ONE, ONE], 1)]));
}

#[tokio::test]
async fn a_full_pool_asks_for_memory() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamAsOfJoin::new(spec(&backend, BACKWARD)).expect("an operator");
    let mut local = op.local_state(&context(Some(1))).await.expect("a task");
    op.emit(&epoch_start(1), &mut local)
        .await
        .expect("an epoch");
    let step = op
        .process(0, &batch(&[(A, ONE, ONE, 1)]), &mut local)
        .expect("a step");
    assert!(
        matches!(step, OperatorOutput::NeedMemory { .. }),
        "{step:?}"
    );
}

/// What a barrier builds is charged before it is built: a Δ that fits the pool, but whose evaluation does not, is
/// refused as often as it is tried and keeps its rows, so a retry with enough memory can still run it.
#[tokio::test]
async fn a_barrier_that_does_not_fit_the_pool_asks_for_memory() {
    let changes = vec![(A, ONE, ONE, 1); 4096];
    for (limit, fits) in [(None, true), (Some(512 * 1024), false)] {
        let backend = Arc::new(MemoryBackend::default());
        let op = StreamAsOfJoin::new(spec(&backend, BACKWARD)).expect("an operator");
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
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(1),
            kind: BarrierKind::EpochOnly,
        });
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

#[test]
fn a_join_it_cannot_run_is_refused() {
    let backend = Arc::new(MemoryBackend::default());
    let refused = |change: fn(&mut StreamAsOfJoinSpec)| {
        let mut spec = spec(&backend, BACKWARD);
        change(&mut spec);
        StreamAsOfJoin::new(spec)
            .expect_err("a join it cannot run")
            .to_string()
    };
    let error = refused(|spec| spec.join.null_safe = vec![true]);
    assert!(error.contains("compares its keys with `=`"), "{error}");
    let error = refused(|spec| {
        spec.join.inputs.pop();
    });
    assert!(error.contains("two inputs, not 1"), "{error}");
    let error = refused(|spec| spec.right_value = 7);
    assert!(error.contains("no column 7"), "{error}");
    let error = refused(|spec| {
        let mut fields: Vec<Field> = (spec.join.inputs[1].schema.fields().iter())
            .map(|f| f.as_ref().clone())
            .collect();
        fields[1] = Field::new("v", arrow_schema::DataType::Int32, true);
        spec.join.inputs[1].schema = Arc::new(Schema::new(fields));
    });
    assert!(error.contains("compares a value of"), "{error}");
}

#[test]
fn only_a_left_outer_join_pads_the_right_side() {
    let backend = Arc::new(MemoryBackend::default());
    for left_outer in [false, true] {
        let mut spec = spec(
            &backend,
            On {
                left_outer,
                ..BACKWARD
            },
        );
        let field = |name| Field::new(name, arrow_schema::DataType::Utf8, false);
        for side in &mut spec.join.inputs {
            side.schema = Arc::new(Schema::new(vec![field("k"), field("v"), field("p")]));
        }
        let op = StreamAsOfJoin::new(spec).expect("an operator");
        let nullable: Vec<bool> = op.schema.fields().iter().map(|f| f.is_nullable()).collect();
        assert_eq!(nullable[..3], [false; 3]);
        assert_eq!(nullable[3..], [left_outer; 3]);
    }
}

const KEYS: [Text; 3] = [None, A, B];
const VALUES: [Text; 4] = [None, ONE, TWO, THREE];
const PAYLOADS: [Text; 3] = [None, ONE, TWO];

/// The copies of each input's rows.
type Copies = [BTreeMap<[Text; 3], i64>; 2];

/// The join of the inputs by its definition: every right row is looked at for every left row.
fn full_join([left, right]: &Copies, on: On) -> Sink {
    let mut joined = Sink::new();
    for (l, &copies) in left.iter().filter(|(_, copies)| **copies != 0) {
        let near = right
            .iter()
            .filter(|(r, copies)| {
                let order = l[1].zip(r[1]).map(|(l, r)| r.cmp(l));
                let in_range = order.is_some_and(|order| {
                    (order.is_eq() && on.allow_exact)
                        || (order.is_gt() && on.forward)
                        || (order.is_lt() && !on.forward)
                });
                let residual = l[2].zip(r[2]).is_some_and(|(l, r)| l < r);
                **copies != 0
                    && l[0].is_some()
                    && l[0] == r[0]
                    && in_range
                    && (!on.residual || residual)
            })
            .map(|(r, _)| [r[1], r[2], r[0]]);
        let found = if on.forward { near.min() } else { near.max() };
        let right = match found {
            Some([value, payload, key]) => [key, value, payload],
            None if on.left_outer => [None; 3],
            None => continue,
        };
        let row = l.iter().chain(&right).map(|v| v.map(str::to_owned));
        *joined.entry(row.collect()).or_default() += copies;
    }
    joined
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Whatever the epochs, barrier kinds and restarts, the sink holds the full join of the inputs, for every way to
    /// match.
    #[test]
    fn the_sink_holds_the_full_join(
        epochs in prop::collection::vec(
            (
                prop::collection::vec(
                    (
                        0..2_usize,
                        0..KEYS.len(),
                        0..VALUES.len(),
                        0..PAYLOADS.len(),
                        any::<bool>(),
                    ),
                    0..12,
                ),
                0..3_u8,
            ),
            1..6,
        )
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
        for on in conditions() {
            runtime.block_on(async {
                let backend = Arc::new(MemoryBackend::default());
                let spec = spec(&backend, on);
                let mut run = Run::new(spec.clone()).await;
                let mut copies = Copies::default();
                for (changes, barrier) in &epochs {
                    // One batch a change, so the inputs alternate; a row is retracted only when it is there.
                    let changes: Vec<(u32, [Change; 1])> = changes
                        .iter()
                        .map(|&(input, key, value, payload, insert)| {
                            let row = [KEYS[key], VALUES[value], PAYLOADS[payload]];
                            let count = copies[input].entry(row).or_default();
                            let weight = if insert || *count == 0 { 1 } else { -1 };
                            *count += weight;
                            let input = u32::try_from(input).expect("a small number");
                            (input, [(row[0], row[1], row[2], weight)])
                        })
                        .collect();
                    let batches: Vec<Input<'_>> =
                        changes.iter().map(|(input, change)| (*input, change.as_slice())).collect();
                    let kind = if *barrier == 0 { BarrierKind::EpochOnly } else { BarrierKind::Checkpoint };
                    let snapshots = run.epoch(&batches, kind).await.expect("an epoch");
                    assert_eq!(run.sink, full_join(&copies, on), "{on:?}");
                    if *barrier == 2 {
                        run = run.restart(spec.clone(), snapshots).await;
                    }
                }
            });
        }
    }
}

/// A damaged row of either side fails the epoch that reads it.
#[tokio::test]
async fn damaged_state_is_refused() {
    let class = krishiv_common::error::ErrorClass::KrishivIvmStateCorrupt;
    crate::ivm_state::damage::refuses_damage(2, class, async |backend| {
        let mut spec = spec(&Arc::default(), BACKWARD);
        spec.join.backend = backend;
        let mut run = Run::new(spec).await;
        let rows: &[Change] = &[(A, ONE, ONE, 1)];
        let kind = BarrierKind::Checkpoint;
        run.epoch(&[(0, rows), (1, rows)], kind).await?;
        run.epoch(&[(0, rows), (1, rows)], kind).await.map(drop)
    })
    .await;
}
