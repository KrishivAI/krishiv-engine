// SPDX-License-Identifier: Apache-2.0
//! The recursive CTE over barriers, checkpoints, restores, its bounds and a full pool, and against the levels
//! computed from the whole inputs.

use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, BooleanArray, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_exec::{Filter, Predicate};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::{MemoryBackend, StateSnapshot};
use krishiv_types::stream::{EpochContext, QueryId, TaskId, WatermarkView};
use proptest::prelude::*;

use super::*;
use crate::delta_join::{DeltaJoinSide, StreamDeltaJoinSpec};
use crate::state_layout::test_layout;

/// A row `(from, to)` of an input and its weight.
type Change = (&'static str, &'static str, i64);
/// The changes of one batch and the input they belong to.
type Input<'a> = (u32, &'a [Change]);
/// The weight of each row `(from, to)`.
type Sink = BTreeMap<(String, String), i64>;

const NODES: [&str; 5] = ["a", "b", "c", "d", "e"];
const UNBOUNDED: LoopBounds = LoopBounds {
    level: 100,
    rows: 1_000_000,
};

fn strings() -> SchemaRef {
    let field = |name: &str| Field::new(name, arrow_schema::DataType::Utf8, true);
    Arc::new(Schema::new(vec![field("from"), field("to")]))
}

/// The pairs whose first `to` is less than the second `from`.
#[derive(Debug)]
struct ToBeforeFrom;

impl Predicate for ToBeforeFrom {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let to = batch.column(0).as_string::<i32>();
        let from = batch.column(1).as_string::<i32>();
        Ok((to.iter().zip(from.iter()))
            .map(|(to, from)| Some(to? < from?))
            .collect())
    }
}

/// The rows that do not go to `d`.
#[derive(Debug)]
struct NotToD;

impl Predicate for NotToD {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let to = batch.column(1).as_string::<i32>();
        Ok(to.iter().map(|to| Some(to? != "d")).collect())
    }
}

/// The join of the loop with input `base`: a path `(from, via)` and an edge `(via, to)` give `(from, to)`.
fn step(backend: &Arc<MemoryBackend>, base: usize) -> TermJoin {
    let side = |keys: usize, kept: usize| DeltaJoinSide {
        schema: strings(),
        keys: vec![keys],
        projection: vec![kept],
    };
    let spec = StreamDeltaJoinSpec {
        operator: StateOperatorId(5),
        inputs: vec![side(1, 0), side(0, 1)],
        null_safe: vec![false],
        residual: None,
        schema: strings(),
        late: LateRetraction::Error,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: OperatorLayout::default(),
        restore: None,
    };
    TermJoin {
        join: Arc::new(StreamDeltaJoin::over(spec).expect("a join")),
        sides: vec![
            TermSide {
                term: Term::Input(0),
                looped: true,
            },
            TermSide {
                term: Term::Input(base),
                looped: false,
            },
        ],
    }
}

/// The join of the loop with input 1 where the loop's `to` is less than the input's `from`: `(to, from)`.
fn later(backend: &Arc<MemoryBackend>) -> TermJoin {
    let mut join = step(backend, 1);
    let mut spec = join.join.spec.clone();
    spec.inputs[0].projection = vec![1];
    spec.inputs[1].projection = vec![0];
    spec.inputs.iter_mut().for_each(|side| side.keys.clear());
    spec.null_safe = Vec::new();
    spec.residual = Some(Arc::new(ToBeforeFrom));
    join.join = Arc::new(StreamDeltaJoin::over(spec).expect("a join"));
    join
}

fn spec(
    backend: &Arc<MemoryBackend>,
    inputs: usize,
    term: Term,
    joins: Vec<TermJoin>,
) -> StreamDeltaLoopSpec {
    StreamDeltaLoopSpec {
        operator: StateOperatorId(5),
        inputs: vec![strings(); inputs],
        schema: strings(),
        bounds: UNBOUNDED,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: test_layout(&state_names(&joins).expect("the names")),
        restore: None,
        term,
        joins,
        chains: Vec::new(),
    }
}

/// Every path: the anchor (input 0), then an edge of input 1 at its end.
fn paths(backend: &Arc<MemoryBackend>) -> StreamDeltaLoopSpec {
    spec(backend, 2, Term::Join(0), vec![step(backend, 1)])
}

/// Every path whose next edge is of input 1, or of input 2 and not to `d`.
fn two_kinds(backend: &Arc<MemoryBackend>) -> StreamDeltaLoopSpec {
    let filtered = Term::Chain(0, Box::new(Term::Join(1)));
    let not_to_d: Arc<dyn Operator> = Filter::new(strings(), Arc::new(NotToD));
    StreamDeltaLoopSpec {
        chains: vec![vec![not_to_d]],
        ..spec(
            backend,
            3,
            Term::Union(vec![Term::Join(0), filtered]),
            vec![step(backend, 1), step(backend, 2)],
        )
    }
}

fn batch(changes: &[Change]) -> Batch {
    let from: StringArray = changes.iter().map(|c| Some(c.0)).collect();
    let to: StringArray = changes.iter().map(|c| Some(c.1)).collect();
    let columns: Vec<ArrayRef> = vec![Arc::new(from), Arc::new(to)];
    let data = RecordBatch::try_new(strings(), columns).expect("a batch");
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

fn barrier(epoch: u64, kind: BarrierKind) -> EmitTrigger {
    EmitTrigger::Barrier(BarrierFrame {
        epoch: EpochId(epoch),
        kind,
    })
}

/// The one task of the operator, driven epoch by epoch.
struct Run {
    op: StreamDeltaLoop,
    local: LocalState,
    epoch: u64,
    sink: Sink,
}

impl Run {
    async fn new(spec: StreamDeltaLoopSpec) -> Self {
        let op = StreamDeltaLoop::new(spec).expect("an operator");
        let local = op.local_state(&context(None)).await.expect("a task");
        Self {
            op,
            local,
            epoch: 0,
            sink: Sink::new(),
        }
    }

    /// The same query, started again from `restore`.
    async fn restart(self, spec: StreamDeltaLoopSpec, restore: Vec<StateSnapshot>) -> Self {
        let restore = RestoreFrom::for_tests(&restore);
        Self {
            epoch: self.epoch,
            sink: self.sink,
            ..Self::new(StreamDeltaLoopSpec { restore, ..spec }).await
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
        loop {
            let barrier = barrier(self.epoch, kind);
            match self.op.emit(&barrier, &mut self.local).await? {
                EmitStep::Batch(output) => {
                    let (columns, weights) = concat(&[output], 2)?;
                    let value = |at: usize, row| columns[at].as_string::<i32>().value(row);
                    for (row, weight) in weights.into_iter().enumerate() {
                        let key = (value(0, row).to_owned(), value(1, row).to_owned());
                        *self.sink.entry(key).or_default() += weight;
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
        self.epoch(batches, BarrierKind::EpochOnly)
            .await
            .expect("an epoch");
    }
}

fn sink(rows: &[Change]) -> Sink {
    (rows.iter())
        .map(|&(from, to, weight)| ((from.to_owned(), to.to_owned()), weight))
        .collect()
}

#[tokio::test]
async fn a_path_grows_and_shrinks_with_its_edges() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(paths(&backend)).await;
    let edges = [("a", "b", 1), ("b", "c", 1), ("c", "d", 1)];
    run.step(&[(0, &[("a", "b", 1)]), (1, &edges)]).await;
    let chain = [("a", "b", 1), ("a", "c", 1), ("a", "d", 1)];
    assert_eq!(run.sink, sink(&chain));
    // Only an edge: each level meets it with the rows it had.
    run.step(&[(1, &[("b", "c", -1), ("b", "d", 1)])]).await;
    assert_eq!(run.sink, sink(&[("a", "b", 1), ("a", "d", 1)]));
    // Only the anchor, which now starts two levels further down.
    run.step(&[(0, &[("a", "b", -1), ("a", "c", 1)])]).await;
    assert_eq!(run.sink, sink(&[("a", "c", 1), ("a", "d", 1)]));
    run.step(&[(0, &[("a", "c", -1)])]).await;
    assert_eq!(run.sink, Sink::new());
}

/// The same row at two levels is counted twice, as `UNION ALL` does, and taken back level by level.
#[tokio::test]
async fn a_row_of_two_levels_counts_twice() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(paths(&backend)).await;
    let edges = [("b", "c", 1), ("c", "d", 1), ("b", "d", 1)];
    run.step(&[(0, &[("a", "b", 1)]), (1, &edges)]).await;
    let both = [("a", "b", 1), ("a", "c", 1), ("a", "d", 2)];
    assert_eq!(run.sink, sink(&both));
    run.step(&[(1, &[("b", "d", -1)])]).await;
    let one = [("a", "b", 1), ("a", "c", 1), ("a", "d", 1)];
    assert_eq!(run.sink, sink(&one));
}

#[tokio::test]
async fn an_epoch_without_input_changes_nothing() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(paths(&backend)).await;
    run.step(&[]).await;
    run.step(&[(0, &[])]).await;
    run.step(&[(1, &[("a", "b", 1)])]).await;
    assert_eq!(run.sink, Sink::new());
    run.step(&[(0, &[("a", "a", 1)])]).await;
    assert_eq!(run.sink, sink(&[("a", "a", 1), ("a", "b", 1)]));
}

#[tokio::test]
async fn a_join_on_no_key_meets_every_row_of_the_level() {
    let backend = Arc::new(MemoryBackend::default());
    let of = || spec(&backend, 2, Term::Join(0), vec![later(&backend)]);
    let mut run = Run::new(of()).await;
    let nodes = [("b", "", 1), ("c", "", 1)];
    run.step(&[(0, &[("", "a", 1)]), (1, &nodes)]).await;
    let all = [("", "a", 1), ("a", "b", 1), ("a", "c", 1), ("b", "c", 1)];
    assert_eq!(run.sink, sink(&all));
    run.step(&[(1, &[("b", "", -1)])]).await;
    assert_eq!(run.sink, sink(&[("", "a", 1), ("a", "c", 1)]));
}

/// The levels and the rows of each are read again after a restart.
#[tokio::test]
async fn a_restored_task_goes_on_from_its_levels() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(paths(&backend)).await;
    let edges = [("b", "c", 1), ("c", "d", 1)];
    let snapshots = run
        .epoch(
            &[(0, &[("a", "b", 1)]), (1, &edges)],
            BarrierKind::Checkpoint,
        )
        .await
        .expect("a checkpoint");
    assert_eq!(
        snapshots.len(),
        1,
        "the levels and the join's sides are in one state"
    );
    // Not in the checkpoint, so the restarted task does not have it.
    let sink_then = run.sink.clone();
    run.step(&[(1, &[("d", "e", 1)])]).await;
    run.sink = sink_then;

    let mut run = run.restart(paths(&backend), snapshots).await;
    run.step(&[(1, &[("c", "d", -1), ("c", "e", 1)])]).await;
    let after = [("a", "b", 1), ("a", "c", 1), ("a", "e", 1)];
    assert_eq!(run.sink, sink(&after));
}

/// A cycle has no end, so a refresh meets the limit that the full query meets.
#[tokio::test]
async fn a_recursion_past_its_bounds_is_refused() {
    let cycle: [Input<'_>; 2] = [(0, &[("a", "b", 1)]), (1, &[("b", "c", 1), ("c", "b", 1)])];
    for (bounds, class) in [
        (
            LoopBounds {
                level: 10,
                ..UNBOUNDED
            },
            "RECURSION_LEVEL_LIMIT_EXCEEDED",
        ),
        (
            LoopBounds {
                rows: 10,
                ..UNBOUNDED
            },
            "RECURSION_ROW_LIMIT_EXCEEDED",
        ),
    ] {
        let backend = Arc::new(MemoryBackend::default());
        let mut run = Run::new(StreamDeltaLoopSpec {
            bounds,
            ..paths(&backend)
        })
        .await;
        let error = run
            .epoch(&cycle, BarrierKind::EpochOnly)
            .await
            .expect_err("no end");
        assert!(error.to_string().contains(class), "{error}");
    }
}

/// A refused evaluation keeps the changes and leaves the state, so it can be tried again.
#[tokio::test]
async fn a_recursion_that_does_not_fit_the_pool_asks_for_memory() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamDeltaLoop::new(paths(&backend)).expect("an operator");
    let context = context(Some(512 * 1024));
    let mut local = op.local_state(&context).await.expect("a task");
    op.emit(&epoch_start(1), &mut local)
        .await
        .expect("an epoch");
    let anchor = vec![("a", "b", 1); 4096];
    for (input, changes) in [(0, &anchor[..]), (1, &[("b", "c", 1)])] {
        let step = op
            .process(input, &batch(changes), &mut local)
            .expect("a step");
        assert!(
            matches!(step, OperatorOutput::NeedMoreInput(None)),
            "{step:?}"
        );
    }
    let held = task_of(&mut local).expect("the task").memory.size();
    for _ in 0..2 {
        let barrier = barrier(1, BarrierKind::EpochOnly);
        let step = op.emit(&barrier, &mut local).await.expect("a step");
        assert!(matches!(step, EmitStep::NeedMemory { .. }), "{step:?}");
        let task = task_of(&mut local).expect("the task");
        assert_eq!(task.memory.size(), held, "only the changes are still held");
        assert!(task.pending.iter().all(|pending| !pending.is_empty()));
    }
}

#[tokio::test]
async fn the_memory_of_an_epoch_is_given_back_at_the_checkpoint() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(paths(&backend)).await;
    run.step(&[(0, &[("a", "b", 1)]), (1, &[("b", "c", 1)])])
        .await;
    let held = task_of(&mut run.local).expect("the task").memory.size();
    assert!(held > 0, "the writes wait for the checkpoint");
    run.epoch(&[], BarrierKind::Checkpoint)
        .await
        .expect("a checkpoint");
    assert_eq!(task_of(&mut run.local).expect("the task").memory.size(), 0);
}

#[tokio::test]
async fn a_batch_or_a_spec_that_does_not_fit_is_refused() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(paths(&backend)).await;
    let early = run.op.process(0, &batch(&[]), &mut run.local);
    let text = early.expect_err("no epoch").to_string();
    assert!(text.contains("before its epoch started"), "{text}");
    run.step(&[]).await;
    let other = run.op.process(2, &batch(&[]), &mut run.local);
    let text = other.expect_err("two inputs").to_string();
    assert!(text.contains("has no input 2"), "{text}");

    let without = spec(&backend, 0, Term::Input(0), Vec::new());
    let text = StreamDeltaLoop::new(without).expect_err("no anchor");
    assert!(text.to_string().contains("has no anchor"), "{text}");
    let mut misses = paths(&backend);
    misses.joins[0].sides.pop();
    let text = StreamDeltaLoop::new(misses).expect_err("one side");
    assert!(text.to_string().contains("misses a side"), "{text}");
}

/// The copies of each edge `NODES[from] -> NODES[to]`, `from < to`, of one input.
type Copies = BTreeMap<(usize, usize), i64>;

/// The levels of [`two_kinds`] over whole inputs, summed.
fn levels(inputs: &[Copies; 3]) -> Sink {
    let mut level = inputs[0].clone();
    let mut sum = Copies::new();
    while !level.is_empty() {
        let mut next = Copies::new();
        for (&(from, via), &n) in &level {
            *sum.entry((from, via)).or_default() += n;
            for (kind, edges) in inputs[1..].iter().enumerate() {
                for (&(start, to), &m) in edges {
                    if start == via && (kind == 0 || NODES[to] != "d") {
                        *next.entry((from, to)).or_default() += n * m;
                    }
                }
            }
        }
        level = next;
    }
    (sum.into_iter())
        .map(|((from, to), n)| ((NODES[from].to_owned(), NODES[to].to_owned()), n))
        .collect()
}

/// An edge of an input, and how many copies of it the epoch leaves.
fn change() -> impl Strategy<Value = (usize, usize, usize, i64)> {
    (0..3_usize, 0..4_usize, 1..5_usize, 0..3_i64)
        .prop_map(|(input, from, to, copies)| (input, from.min(to - 1), to, copies))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// After every epoch the sink holds the levels of the whole inputs, also over restarts.
    #[test]
    fn the_sink_holds_every_level(
        epochs in prop::collection::vec((prop::collection::vec(change(), 0..8), any::<bool>()), 1..6)
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
        runtime.block_on(async {
            let backend = Arc::new(MemoryBackend::default());
            let mut run = Run::new(two_kinds(&backend)).await;
            let mut inputs = <[Copies; 3]>::default();
            for (changes, restart) in epochs {
                let mut deltas: [Vec<Change>; 3] = Default::default();
                for (input, from, to, copies) in changes {
                    let old = inputs[input].insert((from, to), copies).unwrap_or(0);
                    if copies != old {
                        deltas[input].push((NODES[from], NODES[to], copies - old));
                    }
                    inputs[input].retain(|_, copies| *copies != 0);
                }
                let batches: Vec<Input<'_>> =
                    (0..).zip(&deltas).map(|(at, delta)| (at, &delta[..])).collect();
                let kind = if restart { BarrierKind::Checkpoint } else { BarrierKind::EpochOnly };
                let snapshots = run.epoch(&batches, kind).await.expect("an epoch");
                prop_assert_eq!(&run.sink, &levels(&inputs));
                if restart {
                    run = run.restart(two_kinds(&backend), snapshots).await;
                }
            }
            Ok(())
        })?;
    }
}

/// A damaged row of a level or of a join's side fails the epoch that reads it.
#[tokio::test]
async fn damaged_state_is_refused() {
    let class = krishiv_common::error::ErrorClass::KrishivIvmStateCorrupt;
    crate::ivm_state::damage::refuses_damage(3, class, async |backend| {
        let mut run = Run::new(StreamDeltaLoopSpec {
            backend,
            ..paths(&Arc::default())
        })
        .await;
        let (anchor, edge): (&[Change], &[Change]) = (&[("a", "b", 1)], &[("b", "c", 1)]);
        let kind = BarrierKind::Checkpoint;
        run.epoch(&[(0, anchor), (1, edge)], kind).await?;
        run.epoch(&[(0, anchor), (1, edge)], kind).await.map(drop)
    })
    .await;
}
