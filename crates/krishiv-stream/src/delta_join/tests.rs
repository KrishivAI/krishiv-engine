// SPDX-License-Identifier: Apache-2.0
//! The delta join over barriers, checkpoints, restores and a full pool, and against a full join of the inputs.

use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::{Array, BooleanArray, StringArray};
use arrow_schema::{Field, Schema};
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::MemoryBackend;
use krishiv_state::StateSnapshot;
use krishiv_types::stream::{EpochContext, QueryId, TaskId, WatermarkView};
use proptest::prelude::*;

use super::*;
use crate::ivm_state::dropped;
use crate::state_layout::{RestoreFrom, test_layout};

/// A change of one input: its key, its value and its weight.
type Change = (Option<&'static str>, Option<&'static str>, i64);
/// The changes of one batch and the input they belong to.
type Input<'a> = (u32, &'a [Change]);
/// The weight a sink holds for each joined row.
type Sink = BTreeMap<Vec<Option<String>>, i64>;

/// Keeps the rows whose first value (column 1) is less than the second one (column 3).
#[derive(Debug)]
struct FirstValueLess;

impl Predicate for FirstValueLess {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let left = batch.column(1).as_string::<i32>();
        let right = batch.column(3).as_string::<i32>();
        Ok(left
            .iter()
            .zip(right.iter())
            .map(|(l, r)| Some(l? < r?))
            .collect())
    }
}

/// Fails on a pair of the values 1 and 2, as an ANSI expression does on a row it cannot compute.
#[derive(Debug)]
struct FailsOnOneAndTwo;

impl Predicate for FailsOnOneAndTwo {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let left = batch.column(1).as_string::<i32>();
        let right = batch.column(3).as_string::<i32>();
        if left.iter().zip(right.iter()).any(|pair| pair == (ONE, TWO)) {
            return Err(internal("the condition ran on a pair of no snapshot"));
        }
        Ok(vec![true; batch.num_rows()].into())
    }
}

fn strings(names: &[&str]) -> SchemaRef {
    let field = |name: &&str| Field::new(*name, arrow_schema::DataType::Utf8, true);
    Arc::new(Schema::new(names.iter().map(field).collect::<Vec<_>>()))
}

/// A join of `inputs` inputs `(k, v)` on `k`, which returns every column.
fn spec(backend: &Arc<MemoryBackend>, inputs: usize) -> StreamDeltaJoinSpec {
    let side = DeltaJoinSide {
        schema: strings(&["k", "v"]),
        keys: vec![0],
        projection: vec![0, 1],
    };
    let keys = [JoinKey {
        data_type: DataType::String,
        null_safe: false,
    }];
    let names = StreamDeltaJoin::state_names(StateOperatorId(5), inputs, &keys);
    StreamDeltaJoinSpec {
        operator: StateOperatorId(5),
        inputs: vec![side; inputs],
        null_safe: vec![false],
        residual: None,
        schema: strings(&["k", "v"].repeat(inputs)),
        late: LateRetraction::Error,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: test_layout(&names.expect("the names")),
        restore: None,
    }
}

/// A join of two inputs `(k, v)` with no key, which returns every column.
fn keyless(backend: &Arc<MemoryBackend>) -> StreamDeltaJoinSpec {
    let mut spec = spec(backend, 2);
    for side in &mut spec.inputs {
        side.keys = Vec::new();
    }
    spec.null_safe = Vec::new();
    spec
}

fn batch(changes: &[Change]) -> Batch {
    let keys: StringArray = changes.iter().map(|c| c.0).collect();
    let values: StringArray = changes.iter().map(|c| c.1).collect();
    let data = RecordBatch::try_new(strings(&["k", "v"]), vec![Arc::new(keys), Arc::new(values)])
        .expect("a batch");
    let weights = Int64Array::from_iter_values(changes.iter().map(|c| c.2));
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
    op: StreamDeltaJoin,
    local: LocalState,
    epoch: u64,
    sink: Sink,
}

impl Run {
    async fn new(spec: StreamDeltaJoinSpec) -> Self {
        let op = StreamDeltaJoin::new(spec).expect("an operator");
        let local = op.local_state(&context(None)).await.expect("a task");
        Self {
            op,
            local,
            epoch: 0,
            sink: Sink::new(),
        }
    }

    /// The same query, started again from `restore`.
    async fn restart(self, spec: StreamDeltaJoinSpec, restore: Vec<StateSnapshot>) -> Self {
        Self {
            epoch: self.epoch,
            sink: self.sink,
            ..Self::new(StreamDeltaJoinSpec {
                restore: RestoreFrom::for_tests(&restore),
                ..spec
            })
            .await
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
                            let column = column.as_string::<i32>();
                            column.is_valid(row).then(|| column.value(row).to_owned())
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
fn sink(rows: &[(&[Option<&str>], i64)]) -> Sink {
    rows.iter()
        .map(|(row, weight)| (row.iter().map(|v| v.map(str::to_owned)).collect(), *weight))
        .collect()
}

const A: Option<&str> = Some("a");
const B: Option<&str> = Some("b");
const ONE: Option<&str> = Some("1");
const TWO: Option<&str> = Some("2");

#[tokio::test]
async fn changes_of_both_inputs_in_one_epoch_meet_once() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, 2)).await;
    run.step(&[(0, &[(A, ONE, 1), (B, ONE, 1)]), (1, &[(A, TWO, 2)])])
        .await;
    assert_eq!(run.sink, sink(&[(&[A, ONE, A, TWO], 2)]));
    // Both sides of the stored pair change together, and a stored row meets a new one.
    run.step(&[
        (1, &[(A, TWO, -1), (B, TWO, 1)]),
        (0, &[(A, ONE, -1), (A, TWO, 1)]),
    ])
    .await;
    assert_eq!(
        run.sink,
        sink(&[(&[A, TWO, A, TWO], 1), (&[B, ONE, B, TWO], 1)])
    );
}

#[tokio::test]
async fn an_epoch_without_input_changes_nothing() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, 2)).await;
    run.step(&[]).await;
    run.step(&[(0, &[])]).await;
    run.step(&[(0, &[(A, ONE, 1)])]).await;
    assert_eq!(run.sink, Sink::new());
}

#[tokio::test]
async fn three_inputs_join_on_one_key() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, 3)).await;
    run.step(&[(2, &[(A, ONE, 1)]), (0, &[(A, ONE, 1)])]).await;
    assert_eq!(run.sink, Sink::new());
    run.step(&[(1, &[(A, TWO, 1)]), (2, &[(A, TWO, 1)])]).await;
    assert_eq!(
        run.sink,
        sink(&[
            (&[A, ONE, A, TWO, A, ONE], 1),
            (&[A, ONE, A, TWO, A, TWO], 1)
        ])
    );
    run.step(&[(0, &[(A, ONE, -1)])]).await;
    assert_eq!(run.sink, Sink::new());
}

#[tokio::test]
async fn null_keys_meet_only_when_null_safe() {
    let rows: [Input<'_>; 2] = [(0, &[(None, ONE, 1)]), (1, &[(None, TWO, 1)])];
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, 2)).await;
    run.step(&rows).await;
    assert_eq!(run.sink, Sink::new());

    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(StreamDeltaJoinSpec {
        null_safe: vec![true],
        ..spec(&backend, 2)
    })
    .await;
    run.step(&rows).await;
    assert_eq!(run.sink, sink(&[(&[None, ONE, None, TWO], 1)]));
}

#[tokio::test]
async fn the_residual_condition_drops_false_and_null() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(StreamDeltaJoinSpec {
        residual: Some(Arc::new(FirstValueLess)),
        ..spec(&backend, 2)
    })
    .await;
    run.step(&[
        (0, &[(A, ONE, 1), (A, TWO, 1), (A, None, 1)]),
        (1, &[(A, TWO, 1)]),
    ])
    .await;
    assert_eq!(run.sink, sink(&[(&[A, ONE, A, TWO], 1)]));
    run.step(&[(1, &[(A, TWO, -1)])]).await;
    assert_eq!(run.sink, Sink::new());
}

/// The left row arrives as its only match leaves: no snapshot has the pair, so the condition must not see it.
#[tokio::test]
async fn the_residual_condition_never_sees_a_pair_of_no_snapshot() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(StreamDeltaJoinSpec {
        residual: Some(Arc::new(FailsOnOneAndTwo)),
        ..spec(&backend, 2)
    })
    .await;
    run.step(&[(1, &[(A, TWO, 1)])]).await;
    run.step(&[(0, &[(A, ONE, 1)]), (1, &[(A, TWO, -1), (A, ONE, 1)])])
        .await;
    assert_eq!(run.sink, sink(&[(&[A, ONE, A, ONE], 1)]));
    // The other way round: the left row leaves as the match arrives.
    run.step(&[(0, &[(A, ONE, -1)]), (1, &[(A, TWO, 1)])]).await;
    assert_eq!(run.sink, Sink::new());
}

#[tokio::test]
async fn without_a_key_every_row_meets_every_row() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(keyless(&backend)).await;
    run.step(&[(0, &[(A, ONE, 1), (None, ONE, 2)])]).await;
    assert_eq!(run.sink, Sink::new());
    run.step(&[(1, &[(B, None, 3)])]).await;
    let expected = sink(&[(&[A, ONE, B, None], 3), (&[None, ONE, B, None], 6)]);
    assert_eq!(run.sink, expected);
    // Both sides change: one row leaves, one comes, one loses a copy.
    run.step(&[
        (0, &[(A, ONE, -1), (B, TWO, 1)]),
        (1, &[(B, None, -1), (A, TWO, 1)]),
    ])
    .await;
    let expected = sink(&[
        (&[None, ONE, B, None], 4),
        (&[B, TWO, B, None], 2),
        (&[None, ONE, A, TWO], 2),
        (&[B, TWO, A, TWO], 1),
    ]);
    assert_eq!(run.sink, expected);
}

#[tokio::test]
async fn without_a_key_the_condition_sees_the_pairs_of_a_snapshot_only() {
    let backend = Arc::new(MemoryBackend::default());
    let less = StreamDeltaJoinSpec {
        residual: Some(Arc::new(FirstValueLess)),
        ..keyless(&backend)
    };
    let mut run = Run::new(less).await;
    run.step(&[
        (0, &[(A, ONE, 1), (A, TWO, 1), (A, None, 1)]),
        (1, &[(B, TWO, 1), (B, ONE, 1)]),
    ])
    .await;
    assert_eq!(run.sink, sink(&[(&[A, ONE, B, TWO], 1)]));

    let backend = Arc::new(MemoryBackend::default());
    let fails = StreamDeltaJoinSpec {
        residual: Some(Arc::new(FailsOnOneAndTwo)),
        ..keyless(&backend)
    };
    let mut run = Run::new(fails).await;
    run.step(&[(1, &[(A, TWO, 1)])]).await;
    run.step(&[(0, &[(A, ONE, 1)]), (1, &[(A, TWO, -1), (B, ONE, 1)])])
        .await;
    assert_eq!(run.sink, sink(&[(&[A, ONE, B, ONE], 1)]));
}

/// 300 by 300 rows are more than ten chunks.
#[tokio::test]
async fn a_product_of_many_chunks_is_whole_and_keeps_only_what_passes() {
    let names: Vec<String> = (0..300).map(|n| format!("{n:03}")).collect();
    let data = |value: &dyn Fn(usize) -> String| {
        let keys: StringArray = names.iter().map(Some).collect();
        let values: StringArray = (0..names.len()).map(|n| Some(value(n))).collect();
        let columns: Vec<ArrayRef> = vec![Arc::new(keys), Arc::new(values)];
        let data = RecordBatch::try_new(strings(&["k", "v"]), columns).expect("a batch");
        let weights = Int64Array::from(vec![1; names.len()]);
        Batch::with_weights(data, Weights::Column(weights)).expect("a delta")
    };
    // Row n of the left is less than the rows after n of the right.
    for (residual, expected) in [
        (None, 300 * 300),
        (
            Some(Arc::new(FirstValueLess) as Arc<dyn Predicate>),
            300 * 299 / 2,
        ),
    ] {
        let backend = Arc::new(MemoryBackend::default());
        let spec = StreamDeltaJoinSpec {
            residual,
            ..keyless(&backend)
        };
        let mut run = Run::new(spec).await;
        run.op
            .emit(&epoch_start(1), &mut run.local)
            .await
            .expect("an epoch");
        for input in [0, 1] {
            let batch = data(&|n| names[n].clone());
            run.op
                .process(input, &batch, &mut run.local)
                .expect("a step");
        }
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(1),
            kind: BarrierKind::EpochOnly,
        });
        let (mut rows, mut seen) = (0, std::collections::BTreeSet::new());
        loop {
            match run.op.emit(&barrier, &mut run.local).await.expect("a step") {
                EmitStep::Batch(output) => {
                    let data = output.data();
                    let (left, right) = (data.column(0), data.column(2));
                    let pairs = left.as_string::<i32>().iter().zip(right.as_string::<i32>());
                    seen.extend(pairs.map(|(l, r)| (l.map(str::to_owned), r.map(str::to_owned))));
                    rows += data.num_rows();
                }
                EmitStep::Done(_) => break,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!((rows, seen.len()), (expected, expected));
    }
}

#[tokio::test]
async fn a_restored_task_without_a_key_joins_the_committed_rows() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(keyless(&backend)).await;
    let snapshots = run
        .epoch(
            &[(0, &[(A, ONE, 1), (None, None, 1)]), (1, &[(B, ONE, 1)])],
            BarrierKind::Checkpoint,
        )
        .await
        .expect("a checkpoint");
    let mut run = run.restart(keyless(&backend), snapshots).await;
    run.step(&[(1, &[(B, ONE, -1), (B, TWO, 1)])]).await;
    assert_eq!(
        run.sink,
        sink(&[(&[A, ONE, B, TWO], 1), (&[None, None, B, TWO], 1)])
    );
}

/// The product does not fit: the task asks for memory, keeps its Δ and has not touched the state.
#[tokio::test]
async fn a_product_that_does_not_fit_the_pool_asks_for_memory() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamDeltaJoin::new(keyless(&backend)).expect("an operator");
    let limit = Some(1024 * 1024);
    let mut local = op.local_state(&context(limit)).await.expect("a task");
    op.emit(&epoch_start(1), &mut local)
        .await
        .expect("an epoch");
    let names: Vec<&'static str> = (0..400)
        .map(|n| &*Box::leak(format!("{n}").into_boxed_str()))
        .collect();
    let changes: Vec<Change> = names.iter().map(|n| (Some(*n), ONE, 1)).collect();
    for input in [0, 1] {
        let step = op
            .process(input, &batch(&changes), &mut local)
            .expect("a step");
        assert!(
            matches!(step, OperatorOutput::NeedMoreInput(None)),
            "{step:?}"
        );
    }
    let held = task_of(&mut local).expect("the task").memory.size();
    let barrier = EmitTrigger::Barrier(BarrierFrame {
        epoch: EpochId(1),
        kind: BarrierKind::EpochOnly,
    });
    for _ in 0..2 {
        let step = op.emit(&barrier, &mut local).await.expect("a step");
        assert!(matches!(step, EmitStep::NeedMemory { .. }), "{step:?}");
        let task = task_of(&mut local).expect("the task");
        assert_eq!(task.memory.size(), held, "only the Δ is still held");
    }
}

#[tokio::test]
async fn only_the_projected_columns_are_returned() {
    let backend = Arc::new(MemoryBackend::default());
    let mut projected = spec(&backend, 2);
    projected.inputs[0].projection = vec![1];
    projected.inputs[1].projection = Vec::new();
    projected.schema = strings(&["v"]);
    let mut run = Run::new(projected).await;
    run.step(&[(0, &[(A, ONE, 1)]), (1, &[(A, ONE, 1), (A, TWO, 1)])])
        .await;
    assert_eq!(run.sink, sink(&[(&[ONE], 2)]));
    run.step(&[(1, &[(A, ONE, -1)])]).await;
    assert_eq!(run.sink, sink(&[(&[ONE], 1)]));
}

#[tokio::test]
async fn a_join_without_columns_keeps_its_row_count() {
    let backend = Arc::new(MemoryBackend::default());
    let mut counted = spec(&backend, 2);
    for side in &mut counted.inputs {
        side.projection = Vec::new();
    }
    counted.schema = strings(&[]);
    let mut run = Run::new(counted).await;
    run.step(&[(0, &[(A, ONE, 1), (A, TWO, 1)]), (1, &[(A, ONE, 3)])])
        .await;
    assert_eq!(run.sink, sink(&[(&[], 6)]));
}

#[tokio::test]
async fn a_late_retraction_follows_the_policy() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, 2)).await;
    run.epoch(&[(0, &[(A, ONE, -1)])], BarrierKind::EpochOnly)
        .await
        .expect_err("`error` refuses it");

    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(StreamDeltaJoinSpec {
        late: LateRetraction::WarnDrop,
        ..spec(&backend, 2)
    })
    .await;
    run.step(&[(0, &[(A, ONE, -1)]), (1, &[(A, TWO, 1)])]).await;
    assert_eq!(dropped(&run.op.take_late(&mut run.local)), 1);
    run.step(&[(0, &[(A, ONE, 1)])]).await;
    assert_eq!(run.sink, sink(&[(&[A, ONE, A, TWO], 1)]));
}

#[tokio::test]
async fn a_restored_task_joins_the_committed_rows() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, 2)).await;
    run.step(&[(0, &[(A, ONE, 1)])]).await;
    let snapshots = run
        .epoch(&[(0, &[(B, ONE, 1)])], BarrierKind::Checkpoint)
        .await
        .expect("a checkpoint");
    assert_eq!(snapshots.len(), 1, "one state instance");

    let mut run = run.restart(spec(&backend, 2), snapshots).await;
    run.step(&[(1, &[(A, TWO, 1), (B, TWO, 1)])]).await;
    assert_eq!(
        run.sink,
        sink(&[(&[A, ONE, A, TWO], 1), (&[B, ONE, B, TWO], 1)])
    );
}

#[tokio::test]
async fn a_full_pool_asks_for_memory() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamDeltaJoin::new(spec(&backend, 2)).expect("an operator");
    let mut local = op.local_state(&context(Some(1))).await.expect("a task");
    op.emit(&epoch_start(1), &mut local)
        .await
        .expect("an epoch");
    let step = op
        .process(0, &batch(&[(A, ONE, 1)]), &mut local)
        .expect("a step");
    assert!(
        matches!(step, OperatorOutput::NeedMemory { .. }),
        "{step:?}"
    );
}

#[tokio::test]
async fn the_memory_of_an_epoch_is_given_back_at_the_checkpoint() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend, 2)).await;
    run.step(&[(0, &[(A, ONE, 1)])]).await;
    let held = task_of(&mut run.local).expect("the task").memory.size();
    assert!(held > 0, "the writes wait for the checkpoint");
    run.epoch(&[], BarrierKind::Checkpoint)
        .await
        .expect("a checkpoint");
    assert_eq!(task_of(&mut run.local).expect("the task").memory.size(), 0);
}

/// What a barrier builds is charged before it is built: a Δ that fits the pool, but whose evaluation does not, is
/// refused as often as it is tried and keeps its rows, so a retry with enough memory can still run it.
#[tokio::test]
async fn a_barrier_that_does_not_fit_the_pool_asks_for_memory() {
    let changes = vec![(A, ONE, 1); 4096];
    for (limit, fits) in [(None, true), (Some(512 * 1024), false)] {
        let backend = Arc::new(MemoryBackend::default());
        let op = StreamDeltaJoin::new(spec(&backend, 2)).expect("an operator");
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

/// The slices an exchange makes of one batch are charged once in all, not the whole batch with every slice: this
/// pool holds the batch a few times over, and not once per slice.
#[tokio::test]
async fn slices_of_one_batch_are_charged_by_their_rows() {
    let whole = batch(&vec![(A, ONE, 1); 4096]);
    let size = whole.data().get_array_memory_size();
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamDeltaJoin::new(spec(&backend, 2)).expect("an operator");
    let limit = Some(4 * size);
    let mut local = op.local_state(&context(limit)).await.expect("a task");
    op.emit(&epoch_start(1), &mut local)
        .await
        .expect("an epoch");
    for from in (0..4096).step_by(64) {
        let weights = Weights::Column(Int64Array::from_value(1, 64));
        let slice = Batch::with_weights(whole.data().slice(from, 64), weights).expect("a delta");
        let step = op.process(0, &slice, &mut local).expect("a step");
        assert!(
            matches!(step, OperatorOutput::NeedMoreInput(None)),
            "{from}: {step:?}"
        );
    }
}

/// Field names and nullability inside a key's type do not change its encoding.
#[test]
fn struct_keys_whose_field_names_differ_are_one_type() {
    let backend = Arc::new(MemoryBackend::default());
    let keyed = |name: &str, nullable: bool| {
        let inner = Field::new(name, arrow_schema::DataType::Int64, nullable);
        let key = arrow_schema::DataType::Struct(vec![inner].into());
        Arc::new(Schema::new(vec![
            Field::new("k", key, true),
            Field::new("v", arrow_schema::DataType::Utf8, true),
        ]))
    };
    let mut spec = spec(&backend, 2);
    spec.inputs[0].schema = keyed("a", true);
    spec.inputs[1].schema = keyed("b", false);
    StreamDeltaJoin::new(spec).expect("the key types are equal");
}

#[tokio::test]
async fn a_batch_that_does_not_fit_the_operator_is_refused() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamDeltaJoin::new(spec(&backend, 2)).expect("an operator");
    let mut local = op.local_state(&context(None)).await.expect("a task");
    let row = batch(&[(A, ONE, 1)]);
    op.process(0, &row, &mut local)
        .expect_err("no epoch has started");
    op.emit(&epoch_start(1), &mut local)
        .await
        .expect("an epoch");
    op.process(2, &row, &mut local)
        .expect_err("there is no input 2");
    let narrow = RecordBatch::new_empty(strings(&["k"]));
    let narrow = Batch::with_weights(narrow, Weights::Column(Int64Array::from(Vec::<i64>::new())));
    op.process(0, &narrow.expect("a delta"), &mut local)
        .expect_err("a column is missing");
}

#[test]
fn a_spec_that_does_not_fit_together_is_refused() {
    let backend = Arc::new(MemoryBackend::default());
    let refused = |change: &dyn Fn(&mut StreamDeltaJoinSpec), why: &str| {
        let mut changed = spec(&backend, 2);
        change(&mut changed);
        StreamDeltaJoin::new(changed).expect_err(why);
    };
    StreamDeltaJoin::new(spec(&backend, 2)).expect("unchanged, it is accepted");
    refused(&|s| s.inputs.truncate(1), "one input");
    refused(
        &|s| s.inputs[1].keys = vec![2],
        "a key column that is not there",
    );
    refused(
        &|s| s.inputs[1].projection = vec![0, 2],
        "a projected column that is not there",
    );
    refused(&|s| s.inputs[1].keys = vec![0, 1], "key counts that differ");
    refused(
        &|s| s.null_safe = vec![false, false],
        "a flag without a key",
    );
    refused(
        &|s| {
            *s = spec(&backend, 3);
            s.null_safe = Vec::new();
            for side in &mut s.inputs {
                side.keys = Vec::new();
            }
        },
        "three inputs without a key",
    );
    refused(
        &|s| s.schema = strings(&["k"]),
        "an output of another width",
    );
    refused(
        &|s| {
            s.inputs[1].schema = Arc::new(Schema::new(vec![
                Field::new("k", arrow_schema::DataType::Int64, true),
                Field::new("v", arrow_schema::DataType::Utf8, true),
            ]));
        },
        "key types that differ",
    );
}

const KEYS: [Option<&str>; 3] = [None, A, B];
const VALUES: [Option<&str>; 2] = [None, ONE];

/// The copies of each input's rows, by key and value.
type Copies = Vec<[[i64; VALUES.len()]; KEYS.len()]>;

/// The full join of `inputs`, the way the operator must have kept it.
fn full_join(inputs: &Copies, null_safe: bool) -> Sink {
    let mut joined = Sink::new();
    for (key, name) in KEYS.iter().enumerate() {
        if name.is_none() && !null_safe {
            continue;
        }
        let mut rows = vec![(Vec::new(), 1)];
        for input in inputs {
            let mut next = Vec::new();
            for (row, weight) in &rows {
                for (value, copies) in VALUES.iter().zip(input[key]) {
                    let mut row: Vec<Option<String>> = Vec::clone(row);
                    row.extend([name.map(str::to_owned), value.map(str::to_owned)]);
                    next.push((row, weight * copies));
                }
            }
            rows = next;
        }
        joined.extend(rows.into_iter().filter(|(_, weight)| *weight != 0));
    }
    joined
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Whatever the epochs, barrier kinds and restarts, the sink holds the full join of the inputs.
    #[test]
    fn the_sink_holds_the_full_join(
        inputs in 2..4_usize,
        null_safe in any::<bool>(),
        epochs in prop::collection::vec(
            (
                prop::collection::vec(
                    (0..3_usize, 0..KEYS.len(), 0..VALUES.len(), any::<bool>()),
                    0..12,
                ),
                0..3_u8,
            ),
            1..6,
        )
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
        runtime.block_on(async {
            let backend = Arc::new(MemoryBackend::default());
            let spec = StreamDeltaJoinSpec { null_safe: vec![null_safe], ..spec(&backend, inputs) };
            let mut run = Run::new(spec.clone()).await;
            let mut copies: Copies = vec![[[0; VALUES.len()]; KEYS.len()]; inputs];
            for (changes, barrier) in epochs {
                // One batch a change, so the inputs alternate; a row is retracted only when it is there.
                let changes: Vec<(u32, [Change; 1])> = changes
                    .into_iter()
                    .map(|(input, key, value, insert)| {
                        let input = input % inputs;
                        let count = &mut copies[input][key][value];
                        let weight = if insert || *count == 0 { 1 } else { -1 };
                        *count += weight;
                        let input = u32::try_from(input).expect("a small number");
                        (input, [(KEYS[key], VALUES[value], weight)])
                    })
                    .collect();
                let batches: Vec<Input<'_>> =
                    changes.iter().map(|(input, change)| (*input, change.as_slice())).collect();
                let kind = if barrier == 0 { BarrierKind::EpochOnly } else { BarrierKind::Checkpoint };
                let snapshots = run.epoch(&batches, kind).await.expect("an epoch");
                assert_eq!(run.sink, full_join(&copies, null_safe));
                if barrier == 2 {
                    run = run.restart(spec.clone(), snapshots).await;
                }
            }
        });
    }
}

/// Every pair of the two inputs' rows.
fn product(inputs: &Copies) -> Sink {
    let rows = |input: &[[i64; VALUES.len()]; KEYS.len()]| {
        let mut rows = Vec::new();
        for (key, copies) in KEYS.iter().zip(input) {
            for (value, copies) in VALUES.iter().zip(copies) {
                rows.push(([key.map(str::to_owned), value.map(str::to_owned)], *copies));
            }
        }
        rows
    };
    let mut joined = Sink::new();
    for (left, l) in rows(&inputs[0]) {
        for (right, r) in rows(&inputs[1]) {
            if l * r != 0 {
                joined.insert([left.clone(), right].concat(), l * r);
            }
        }
    }
    joined
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// The same without a key: the sink holds the product of the inputs.
    #[test]
    fn without_a_key_the_sink_holds_the_product(
        epochs in prop::collection::vec(
            (
                prop::collection::vec(
                    (0..2_usize, 0..KEYS.len(), 0..VALUES.len(), any::<bool>()),
                    0..12,
                ),
                0..3_u8,
            ),
            1..6,
        )
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
        runtime.block_on(async {
            let backend = Arc::new(MemoryBackend::default());
            let spec = keyless(&backend);
            let mut run = Run::new(spec.clone()).await;
            let mut copies: Copies = vec![[[0; VALUES.len()]; KEYS.len()]; 2];
            for (changes, barrier) in epochs {
                let changes: Vec<(u32, [Change; 1])> = changes
                    .into_iter()
                    .map(|(input, key, value, insert)| {
                        let count = &mut copies[input][key][value];
                        let weight = if insert || *count == 0 { 1 } else { -1 };
                        *count += weight;
                        let input = u32::try_from(input).expect("a small number");
                        (input, [(KEYS[key], VALUES[value], weight)])
                    })
                    .collect();
                let batches: Vec<Input<'_>> =
                    changes.iter().map(|(input, change)| (*input, change.as_slice())).collect();
                let kind = if barrier == 0 { BarrierKind::EpochOnly } else { BarrierKind::Checkpoint };
                let snapshots = run.epoch(&batches, kind).await.expect("an epoch");
                assert_eq!(run.sink, product(&copies));
                if barrier == 2 {
                    run = run.restart(spec.clone(), snapshots).await;
                }
            }
        });
    }
}

/// A damaged row of either side fails the epoch that reads it, with a key and without one.
#[tokio::test]
async fn damaged_state_is_refused() {
    let class = krishiv_common::error::ErrorClass::KrishivIvmStateCorrupt;
    for of in [|b: &Arc<MemoryBackend>| spec(b, 2), keyless] {
        crate::ivm_state::damage::refuses_damage(2, class, async |backend| {
            let mut run = Run::new(StreamDeltaJoinSpec {
                backend,
                ..of(&Arc::default())
            })
            .await;
            let rows: &[Change] = &[(A, ONE, 1)];
            let kind = BarrierKind::Checkpoint;
            run.epoch(&[(0, rows), (1, rows)], kind).await?;
            run.epoch(&[(0, rows), (1, rows)], kind).await.map(drop)
        })
        .await;
    }
}
