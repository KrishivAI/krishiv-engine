// SPDX-License-Identifier: Apache-2.0
//! The match join over barriers, checkpoints, restores and a full pool, and against a full join of the inputs.

use std::collections::BTreeMap;

use crate::state_layout::RestoreFrom;
use arrow_array::cast::AsArray;
use arrow_array::{Array, BooleanArray, StringArray};
use arrow_schema::{Field, Schema};
use krishiv_exec::Predicate;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::{MemoryBackend, StateBackend, StateOperatorId, StateSnapshot};
use krishiv_types::stream::{EpochContext, EpochId, QueryId, TaskId, WatermarkView};
use proptest::prelude::*;

use super::*;
use crate::delta_join::DeltaJoinSide;
use crate::ivm_state::concat;
use crate::state_layout::{OperatorLayout, test_layout};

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

/// A join of `inputs` inputs `(k, v)` on `k`, which reads every column.
fn join_of(backend: &Arc<MemoryBackend>, inputs: usize) -> StreamDeltaJoinSpec {
    let side = DeltaJoinSide {
        schema: strings(&["k", "v"]),
        keys: vec![0],
        projection: vec![0, 1],
    };
    StreamDeltaJoinSpec {
        operator: StateOperatorId(5),
        inputs: vec![side; inputs],
        null_safe: vec![false],
        residual: None,
        schema: strings(&["k", "v"].repeat(inputs)),
        late: LateRetraction::Error,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: OperatorLayout::default(),
        restore: None,
    }
}

/// How the rows of the two inputs match.
#[derive(Debug, Clone, Copy)]
struct On {
    /// Whether the join compares the keys, and whether NULL is then equal to NULL.
    key: Option<bool>,
    /// Whether the left value must be less than the right one.
    residual: bool,
}

const KEY: On = On {
    key: Some(false),
    residual: false,
};
const KEY_AND_LESS: On = On {
    key: Some(false),
    residual: true,
};

fn spec(backend: &Arc<MemoryBackend>, join_type: JoinType, on: On) -> StreamMatchJoinSpec {
    let mut join = join_of(backend, 2);
    join.null_safe = on.key.into_iter().collect();
    if on.key.is_none() {
        for side in &mut join.inputs {
            side.keys.clear();
        }
    }
    if on.residual {
        join.residual = Some(Arc::new(FirstValueLess));
    }
    let keys: Vec<JoinKey> = (on.key.into_iter())
        .map(|null_safe| JoinKey {
            data_type: krishiv_types::DataType::String,
            null_safe,
        })
        .collect();
    let names = StreamMatchJoin::state_names(join.operator, join_type, on.residual, &keys);
    // A join type the operator refuses has no names.
    join.layout = names.map_or_else(|_| OperatorLayout::default(), |names| test_layout(&names));
    StreamMatchJoinSpec { join, join_type }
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
    op: StreamMatchJoin,
    local: LocalState,
    epoch: u64,
    sink: Sink,
}

impl Run {
    async fn new(spec: StreamMatchJoinSpec) -> Self {
        let op = StreamMatchJoin::new(spec).expect("an operator");
        let local = op.local_state(&context(None)).await.expect("a task");
        Self {
            op,
            local,
            epoch: 0,
            sink: Sink::new(),
        }
    }

    /// The same query, started again from `restore`.
    async fn restart(self, spec: StreamMatchJoinSpec, restore: Vec<StateSnapshot>) -> Self {
        Self {
            epoch: self.epoch,
            sink: self.sink,
            ..Self::new(StreamMatchJoinSpec {
                join: StreamDeltaJoinSpec {
                    restore: RestoreFrom::for_tests(&restore),
                    ..spec.join
                },
                join_type: spec.join_type,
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
                            let valid = column.is_valid(row);
                            valid.then(|| match column.as_boolean_opt() {
                                Some(flags) => flags.value(row).to_string(),
                                None => column.as_string::<i32>().value(row).to_owned(),
                            })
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

/// The join types the operator runs.
const TYPES: [JoinType; 6] = [
    JoinType::LeftOuter,
    JoinType::RightOuter,
    JoinType::FullOuter,
    JoinType::LeftSemi,
    JoinType::LeftAnti,
    JoinType::Existence,
];

/// Every way to match the tests run.
fn conditions() -> Vec<On> {
    [None, Some(false), Some(true)]
        .into_iter()
        .flat_map(|key| [false, true].map(|residual| On { key, residual }))
        .collect()
}

#[tokio::test]
async fn a_left_row_is_padded_until_its_first_match_and_again_after_its_last() {
    let backend = Arc::new(MemoryBackend::default());
    for on in [KEY, KEY_AND_LESS] {
        let mut run = Run::new(spec(&backend, JoinType::LeftOuter, on)).await;
        run.step(&[(0, &[(A, ONE, 1)])]).await;
        let padded = sink(&[(&[A, ONE, None, None], 1)]);
        assert_eq!(run.sink, padded, "{on:?}");
        run.step(&[(1, &[(A, TWO, 1)])]).await;
        assert_eq!(run.sink, sink(&[(&[A, ONE, A, TWO], 1)]), "{on:?}");
        run.step(&[(1, &[(A, TWO, 1)])]).await;
        assert_eq!(run.sink, sink(&[(&[A, ONE, A, TWO], 2)]), "{on:?}");
        run.step(&[(1, &[(A, TWO, -2)])]).await;
        assert_eq!(run.sink, padded, "{on:?}");
    }
}

#[tokio::test]
async fn a_row_whose_matches_all_fail_the_residual_is_unmatched() {
    let backend = Arc::new(MemoryBackend::default());
    let rows: [Input<'_>; 2] = [(0, &[(A, TWO, 1)]), (1, &[(A, ONE, 1)])];
    let mut run = Run::new(spec(&backend, JoinType::FullOuter, KEY_AND_LESS)).await;
    run.step(&rows).await;
    assert_eq!(
        run.sink,
        sink(&[(&[A, TWO, None, None], 1), (&[None, None, A, ONE], 1)])
    );
    let mut run = Run::new(spec(&backend, JoinType::LeftSemi, KEY_AND_LESS)).await;
    run.step(&rows).await;
    assert_eq!(run.sink, Sink::new());
}

#[tokio::test]
async fn changes_of_both_sides_in_one_epoch_show_one_result() {
    let backend = Arc::new(MemoryBackend::default());
    for on in [KEY, KEY_AND_LESS] {
        let mut run = Run::new(spec(&backend, JoinType::LeftAnti, on)).await;
        run.step(&[(1, &[(A, TWO, 1)])]).await;
        // The left row arrives as its only match leaves, and another one as its match arrives.
        run.step(&[
            (0, &[(A, ONE, 1), (B, ONE, 1)]),
            (1, &[(A, TWO, -1), (B, TWO, 1)]),
        ])
        .await;
        assert_eq!(run.sink, sink(&[(&[A, ONE], 1)]), "{on:?}");
    }
}

/// The left row arrives as its only match leaves: no snapshot has the pair, so the condition must not see it.
#[tokio::test]
async fn the_residual_condition_never_sees_a_pair_of_no_snapshot() {
    for join_type in TYPES {
        let backend = Arc::new(MemoryBackend::default());
        let mut spec = spec(&backend, join_type, KEY_AND_LESS);
        spec.join.residual = Some(Arc::new(FailsOnOneAndTwo));
        let mut run = Run::new(spec).await;
        run.step(&[(1, &[(A, TWO, 1)])]).await;
        run.step(&[(0, &[(A, ONE, 1)]), (1, &[(A, TWO, -1)])]).await;
        let left: &[Option<&str>] = match join_type {
            JoinType::LeftOuter | JoinType::FullOuter => &[A, ONE, None, None],
            JoinType::LeftAnti => &[A, ONE],
            _ => &[],
        };
        if join_type != JoinType::Existence {
            let rows = [(left, 1)];
            let rows = if left.is_empty() { &[][..] } else { &rows[..] };
            assert_eq!(run.sink, sink(rows), "{join_type:?}");
        }
        // The other way round: the left row leaves as the match arrives.
        run.step(&[(0, &[(A, ONE, -1)]), (1, &[(A, TWO, 1)])]).await;
        let right: &[(&[Option<&str>], i64)] = match join_type {
            JoinType::RightOuter | JoinType::FullOuter => &[(&[None, None, A, TWO], 1)],
            _ => &[],
        };
        assert_eq!(run.sink, sink(right), "{join_type:?}");
    }
}

#[tokio::test]
async fn a_row_with_a_null_key_is_unmatched_unless_null_is_equal_to_null() {
    let backend = Arc::new(MemoryBackend::default());
    let rows: [Input<'_>; 2] = [(0, &[(None, ONE, 2)]), (1, &[(None, TWO, 1)])];
    for residual in [false, true] {
        for (null_safe, flag) in [(false, "false"), (true, "true")] {
            let on = On {
                key: Some(null_safe),
                residual,
            };
            let mut run = Run::new(spec(&backend, JoinType::Existence, on)).await;
            run.step(&rows).await;
            assert_eq!(run.sink, sink(&[(&[None, ONE, Some(flag)], 2)]), "{on:?}");
        }
    }
}

#[tokio::test]
async fn a_restored_task_keeps_the_match_counts() {
    let backend = Arc::new(MemoryBackend::default());
    for (on, tables) in [(KEY, 2), (KEY_AND_LESS, 4)] {
        let spec = spec(&backend, JoinType::FullOuter, on);
        assert_eq!(
            spec.join.layout.states.len(),
            tables,
            "the inputs, and a count for each side: {on:?}"
        );
        let mut run = Run::new(spec.clone()).await;
        let snapshots = run
            .epoch(
                &[(0, &[(A, ONE, 1)]), (1, &[(A, TWO, 2)])],
                BarrierKind::Checkpoint,
            )
            .await
            .expect("a checkpoint");
        assert_eq!(snapshots.len(), 1, "one state instance");

        let mut run = run.restart(spec, snapshots).await;
        run.step(&[(1, &[(A, TWO, -1)])]).await;
        assert_eq!(run.sink, sink(&[(&[A, ONE, A, TWO], 1)]), "{on:?}");
        run.step(&[(1, &[(A, TWO, -1)])]).await;
        assert_eq!(run.sink, sink(&[(&[A, ONE, None, None], 1)]), "{on:?}");
    }
}

#[tokio::test]
async fn a_full_pool_asks_for_memory() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamMatchJoin::new(spec(&backend, JoinType::LeftOuter, KEY)).expect("an operator");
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

/// What a barrier builds is charged before it is built: a Δ that fits the pool, but whose evaluation does not, is
/// refused as often as it is tried and keeps its rows, so a retry with enough memory can still run it.
#[tokio::test]
async fn a_barrier_that_does_not_fit_the_pool_asks_for_memory() {
    let changes = vec![(A, ONE, 1); 4096];
    for (limit, fits) in [(None, true), (Some(512 * 1024), false)] {
        let backend = Arc::new(MemoryBackend::default());
        let op =
            StreamMatchJoin::new(spec(&backend, JoinType::LeftOuter, KEY)).expect("an operator");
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
    for join_type in [
        JoinType::Inner,
        JoinType::NullAwareAnti,
        JoinType::RightSemi,
        JoinType::RightAnti,
    ] {
        let error = StreamMatchJoin::new(spec(&backend, join_type, KEY)).expect_err("its type");
        assert!(error.to_string().contains("cannot run"), "{error}");
    }
    let mut join = join_of(&backend, 3);
    let key = JoinKey {
        data_type: krishiv_types::DataType::String,
        null_safe: false,
    };
    let names = StreamDeltaJoin::state_names(join.operator, 3, &[key]).expect("the names");
    join.layout = test_layout(&names);
    let three = StreamMatchJoinSpec {
        join,
        join_type: JoinType::LeftOuter,
    };
    let error = StreamMatchJoin::new(three).expect_err("three inputs");
    assert!(error.to_string().contains("two inputs, not 3"), "{error}");
}

#[test]
fn the_padded_side_of_the_output_is_nullable() {
    let backend = Arc::new(MemoryBackend::default());
    let nullable = |join_type| {
        let mut spec = spec(&backend, join_type, KEY);
        let field = |name| Field::new(name, arrow_schema::DataType::Utf8, false);
        for side in &mut spec.join.inputs {
            side.schema = Arc::new(Schema::new(vec![field("k"), field("v")]));
        }
        let op = StreamMatchJoin::new(spec).expect("an operator");
        let fields = op.schema.fields();
        fields.iter().map(|f| f.is_nullable()).collect::<Vec<_>>()
    };
    assert_eq!(nullable(JoinType::LeftOuter), [false, false, true, true]);
    assert_eq!(nullable(JoinType::RightOuter), [true, true, false, false]);
    assert_eq!(nullable(JoinType::FullOuter), [true; 4]);
    assert_eq!(nullable(JoinType::LeftSemi), [false; 2]);
    assert_eq!(nullable(JoinType::LeftAnti), [false; 2]);
    assert_eq!(nullable(JoinType::Existence), [false; 3]);
}

const KEYS: [Option<&str>; 3] = [None, A, B];
const VALUES: [Option<&str>; 3] = [None, ONE, TWO];

/// The copies of each input's rows, by key and value.
type Copies = [[[i64; VALUES.len()]; KEYS.len()]; 2];

/// The rows of one input and their copies.
fn rows(copies: &[[i64; VALUES.len()]; KEYS.len()]) -> Vec<([Option<&'static str>; 2], i64)> {
    let row = |(key, values): (usize, &[i64; VALUES.len()])| {
        let row = move |(value, count): (usize, &i64)| ([KEYS[key], VALUES[value]], *count);
        values.iter().enumerate().map(row).collect::<Vec<_>>()
    };
    let rows = copies.iter().enumerate().flat_map(row);
    rows.filter(|(_, count)| *count != 0).collect()
}

/// The join of the inputs by its definition: every pair of rows is compared.
fn full_join(inputs: &Copies, join_type: JoinType, on: On) -> Sink {
    let [left, right] = [rows(&inputs[0]), rows(&inputs[1])];
    let matches = |l: &[Option<&str>; 2], r: &[Option<&str>; 2]| {
        let key = on
            .key
            .is_none_or(|null_safe| l[0] == r[0] && (null_safe || l[0].is_some()));
        key && (!on.residual || matches!((l[1], r[1]), (Some(l), Some(r)) if l < r))
    };
    let mut joined = Sink::new();
    let mut add = |row: Vec<Option<&str>>, weight: i64| {
        let row = row.into_iter().map(|v| v.map(str::to_owned)).collect();
        *joined.entry(row).or_default() += weight;
    };
    let outer = [
        matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter),
        matches!(join_type, JoinType::RightOuter | JoinType::FullOuter),
    ];
    for (l, copies) in &left {
        let matched = right.iter().any(|(r, _)| matches(l, r));
        match join_type {
            JoinType::LeftSemi if matched => add(l.to_vec(), *copies),
            JoinType::LeftAnti if !matched => add(l.to_vec(), *copies),
            JoinType::Existence => {
                let flag = if matched { "true" } else { "false" };
                add(vec![l[0], l[1], Some(flag)], *copies);
            }
            _ if outer[0] && !matched => add(vec![l[0], l[1], None, None], *copies),
            _ => {}
        }
        if outer[0] || outer[1] {
            for (r, others) in right.iter().filter(|(r, _)| matches(l, r)) {
                add(vec![l[0], l[1], r[0], r[1]], copies * others);
            }
        }
    }
    if outer[1] {
        for (r, copies) in &right {
            if !left.iter().any(|(l, _)| matches(l, r)) {
                add(vec![None, None, r[0], r[1]], *copies);
            }
        }
    }
    joined
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Whatever the epochs, barrier kinds and restarts, the sink holds the full join of the inputs, for every join type
    /// and every condition.
    #[test]
    fn the_sink_holds_the_full_join(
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
        for (join_type, on) in TYPES.into_iter().flat_map(|t| conditions().into_iter().map(move |on| (t, on))) {
            runtime.block_on(async {
                let backend = Arc::new(MemoryBackend::default());
                let spec = spec(&backend, join_type, on);
                let mut run = Run::new(spec.clone()).await;
                let mut copies: Copies = [[[0; VALUES.len()]; KEYS.len()]; 2];
                for (changes, barrier) in &epochs {
                    // One batch a change, so the inputs alternate; a row is retracted only when it is there.
                    let changes: Vec<(u32, [Change; 1])> = changes
                        .iter()
                        .map(|&(input, key, value, insert)| {
                            let count = &mut copies[input][key][value];
                            let weight = if insert || *count == 0 { 1 } else { -1 };
                            *count += weight;
                            let input = u32::try_from(input).expect("a small number");
                            (input, [(KEYS[key], VALUES[value], weight)])
                        })
                        .collect();
                    let batches: Vec<Input<'_>> =
                        changes.iter().map(|(input, change)| (*input, change.as_slice())).collect();
                    let kind = if *barrier == 0 { BarrierKind::EpochOnly } else { BarrierKind::Checkpoint };
                    let snapshots = run.epoch(&batches, kind).await.expect("an epoch");
                    assert_eq!(run.sink, full_join(&copies, join_type, on), "{join_type:?} {on:?}");
                    if *barrier == 2 {
                        run = run.restart(spec.clone(), snapshots).await;
                    }
                }
            });
        }
    }
}

/// A damaged row of either side or a damaged match count fails the epoch that reads it.
#[tokio::test]
async fn damaged_state_is_refused() {
    let class = krishiv_common::error::ErrorClass::KrishivIvmStateCorrupt;
    crate::ivm_state::damage::refuses_damage(3, class, async |backend| {
        let mut spec = spec(&Arc::default(), JoinType::LeftOuter, KEY_AND_LESS);
        spec.join.backend = backend;
        let mut run = Run::new(spec).await;
        let [left, right]: [&[Change]; 2] = [&[(A, ONE, 1)], &[(A, TWO, 1)]];
        let kind = BarrierKind::Checkpoint;
        run.epoch(&[(0, left), (1, right)], kind).await?;
        run.epoch(&[(0, left), (1, right)], kind).await.map(drop)
    })
    .await;
}
