// SPDX-License-Identifier: Apache-2.0
//! The distinct over barriers, checkpoints, restores and a full pool, and against a reference.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Mutex;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, StringArray};
use arrow_schema::{Field, Schema};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::ErrorClass;
use krishiv_exec::physical::{OperatorId, PhysNode, RangeNode, StreamDistinctPlan};
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::{
    MemoryBackend, Restore, StateHandle, StateNamespace, StateSlots, StateSnapshot, SweepReport,
    VerifyDepth, VerifyError,
};
use krishiv_types::stream::{EpochContext, TaskId, WatermarkView};
use proptest::prelude::*;

use super::*;
use crate::ivm_state::dropped;
use crate::state_layout::{RestoreFrom, test_layout};

/// A change: a row of two nullable strings and its weight.
type Change = (Option<&'static str>, Option<&'static str>, i64);
/// The weight a sink holds for each row.
type Sink = BTreeMap<(Option<String>, Option<String>), i64>;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("a", arrow_schema::DataType::Utf8, true),
        Field::new("b", arrow_schema::DataType::Utf8, true),
    ]))
}

fn spec(backend: &Arc<MemoryBackend>) -> StreamDistinctSpec {
    let types = [DataType::String, DataType::String];
    let names = StreamDistinct::state_names(StateOperatorId(3), &types).expect("the names");
    StreamDistinctSpec {
        operator: StateOperatorId(3),
        schema: schema(),
        columns: vec![0, 1],
        group_columns: 2,
        late: LateRetraction::Error,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: test_layout(&names),
        restore: None,
    }
}

fn batch(changes: &[Change]) -> Batch {
    let a: StringArray = changes.iter().map(|c| c.0).collect();
    let b: StringArray = changes.iter().map(|c| c.1).collect();
    let data = RecordBatch::try_new(schema(), vec![Arc::new(a), Arc::new(b)]).expect("a batch");
    let weights = Int64Array::from_iter_values(changes.iter().map(|c| c.2));
    Batch::with_weights(data, Weights::Column(weights)).expect("a delta")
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
        exec: exec.expect("a task context"),
        released: crate::ReleasedThrough::default(),
    }
}

/// One task of the operator, driven epoch by epoch.
struct Run {
    op: StreamDistinct,
    local: LocalState,
    epoch: u64,
}

impl Run {
    async fn new(spec: StreamDistinctSpec) -> Self {
        Self::over(spec, 0..KEY_GROUPS).await
    }

    /// The task that owns `key_groups`.
    async fn over(spec: StreamDistinctSpec, key_groups: Range<u32>) -> Self {
        let op = StreamDistinct::new(spec).expect("an operator");
        let context = StreamTaskContext {
            key_groups,
            ..context(None)
        };
        let local = op.local_state(&context).await.expect("a task");
        Self {
            op,
            local,
            epoch: 0,
        }
    }

    /// Runs one epoch and adds its output to `sink`; returns the output rows and any snapshots.
    async fn epoch(
        &mut self,
        batches: &[&[Change]],
        kind: BarrierKind,
        sink: &mut Sink,
    ) -> Result<(Vec<i64>, Vec<StateSnapshot>)> {
        self.epoch += 1;
        let context = EpochContext {
            epoch: EpochId(self.epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
        };
        self.op
            .emit(&EmitTrigger::EpochStart(Arc::new(context)), &mut self.local)
            .await?;
        for changes in batches {
            self.op.process(0, &batch(changes), &mut self.local)?;
        }
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(self.epoch),
            kind,
        });
        let mut emitted = Vec::new();
        loop {
            match self.op.emit(&barrier, &mut self.local).await? {
                EmitStep::Batch(output) => {
                    let (columns, weights) = concat(&[output], 2)?;
                    let a = columns[0].as_string::<i32>();
                    let b = columns[1].as_string::<i32>();
                    for (row, weight) in weights.into_iter().enumerate() {
                        let key = (
                            a.is_valid(row).then(|| a.value(row).to_owned()),
                            b.is_valid(row).then(|| b.value(row).to_owned()),
                        );
                        *sink.entry(key).or_default() += weight;
                        emitted.push(weight);
                    }
                }
                EmitStep::Done(snapshots) => {
                    sink.retain(|_, weight| *weight != 0);
                    return Ok((emitted, snapshots.unwrap_or_default()));
                }
                other => return Err(internal(format!("unexpected step {other:?}"))),
            }
        }
    }
}

const X: Change = (Some("x"), Some("1"), 1);
const NOT_X: Change = (Some("x"), Some("1"), -1);
const NULLS: Change = (None, None, 1);

#[tokio::test]
async fn a_row_appears_with_its_first_copy_and_leaves_with_its_last() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend)).await;
    let mut sink = Sink::new();
    let kind = BarrierKind::EpochOnly;

    let (out, _) = run
        .epoch(&[&[X, X, NULLS], &[X]], kind, &mut sink)
        .await
        .expect("epoch 1");
    assert_eq!(out, [1, 1]);
    let (out, _) = run
        .epoch(&[&[NOT_X, NOT_X, NULLS]], kind, &mut sink)
        .await
        .expect("epoch 2");
    assert_eq!(out, Vec::<i64>::new());
    let (out, _) = run
        .epoch(&[&[NOT_X]], kind, &mut sink)
        .await
        .expect("epoch 3");
    assert_eq!(out, [-1]);
    assert_eq!(sink, Sink::from([((None, None), 1)]));
}

#[tokio::test]
async fn a_retraction_before_its_insertion_in_one_epoch_is_not_late() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend)).await;
    let (out, _) = run
        .epoch(&[&[NOT_X], &[X]], BarrierKind::EpochOnly, &mut Sink::new())
        .await
        .expect("an epoch");
    assert_eq!(out, Vec::<i64>::new());
}

#[tokio::test]
async fn a_late_retraction_follows_the_policy() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend)).await;
    let refused = run
        .epoch(&[&[NOT_X]], BarrierKind::EpochOnly, &mut Sink::new())
        .await
        .expect_err("`error` refuses it");
    assert_eq!(refused.error_class(), ErrorClass::KrishivIvmLateRetraction);
    assert_eq!(refused.sql_state(), Some("22000"));

    let mut run = Run::new(StreamDistinctSpec {
        late: LateRetraction::WarnDrop,
        ..spec(&backend)
    })
    .await;
    let (out, _) = run
        .epoch(&[&[NOT_X]], BarrierKind::EpochOnly, &mut Sink::new())
        .await
        .expect("dropped");
    assert_eq!(out, Vec::<i64>::new());
    assert_eq!(dropped(&run.op.take_late(&mut run.local)), 1);
}

#[tokio::test]
async fn a_restored_task_holds_the_committed_rows() {
    let backend = Arc::new(MemoryBackend::default());
    let mut run = Run::new(spec(&backend)).await;
    let mut sink = Sink::new();
    let (_, snapshots) = run
        .epoch(&[&[X, X]], BarrierKind::Checkpoint, &mut sink)
        .await
        .expect("a checkpoint");
    assert_eq!(snapshots.len(), 1);

    let mut run = {
        let mut restored = Run::new(StreamDistinctSpec {
            restore: RestoreFrom::for_tests(&snapshots),
            ..spec(&backend)
        })
        .await;
        restored.epoch = run.epoch;
        restored
    };
    let (out, _) = run
        .epoch(&[&[NOT_X]], BarrierKind::EpochOnly, &mut sink)
        .await
        .expect("one copy left");
    assert_eq!(out, Vec::<i64>::new());
    let (out, _) = run
        .epoch(&[&[NOT_X]], BarrierKind::EpochOnly, &mut sink)
        .await
        .expect("the last copy");
    assert_eq!(out, [-1]);
    assert_eq!(sink, Sink::new());
}

/// Two tasks checkpoint their halves of the key groups; one task goes on from the snapshots of both.
#[tokio::test]
async fn a_task_restores_from_the_snapshots_of_several_tasks() {
    let backend = Arc::new(MemoryBackend::default());
    let half = KEY_GROUPS / 2;
    let names = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"];
    let (mut low, mut high): (Vec<Change>, Vec<Change>) = (Vec::new(), Vec::new());
    for name in names {
        let change: Change = (Some(name), None, 1);
        let groups = state_groups(spec(&Arc::new(MemoryBackend::default())), &[change]).await;
        assert_eq!(groups.len(), 1);
        let side = if groups[0] < half {
            &mut low
        } else {
            &mut high
        };
        side.push(change);
    }
    assert!(!low.is_empty() && !high.is_empty(), "{low:?} {high:?}");

    let mut sink = Sink::new();
    let mut restore = Vec::new();
    for (groups, changes) in [(0..half, &low), (half..KEY_GROUPS, &high)] {
        let mut run = Run::over(spec(&backend), groups).await;
        let (_, snapshots) = run
            .epoch(&[changes], BarrierKind::Checkpoint, &mut sink)
            .await
            .expect("a checkpoint");
        restore.extend(snapshots);
    }
    assert_eq!(sink.len(), names.len());

    let mut run = Run::new(StreamDistinctSpec {
        restore: RestoreFrom::for_tests(&restore),
        ..spec(&backend)
    })
    .await;
    run.epoch = 1;
    let gone: Vec<Change> = names.map(|name| (Some(name), None, -1)).to_vec();
    let (out, _) = run
        .epoch(&[&gone], BarrierKind::Checkpoint, &mut sink)
        .await
        .expect("every row is known");
    assert_eq!(out, [-1; 12]);
    assert_eq!(sink, Sink::new());
}

#[tokio::test]
async fn a_full_pool_asks_for_memory() {
    let backend = Arc::new(MemoryBackend::default());
    let op = StreamDistinct::new(spec(&backend)).expect("an operator");
    let mut local = op.local_state(&context(Some(1))).await.expect("a task");
    let context = EpochContext {
        epoch: EpochId(1),
        batch_timestamp_us: 0,
        watermark: WatermarkView {
            for_late_events_us: i64::MIN,
            for_eviction_us: i64::MIN,
        },
    };
    op.emit(&EmitTrigger::EpochStart(Arc::new(context)), &mut local)
        .await
        .expect("an epoch");
    let step = op.process(0, &batch(&[X]), &mut local).expect("a step");
    assert!(
        matches!(step, OperatorOutput::NeedMemory { .. }),
        "{step:?}"
    );
}

/// The spec of a distinct aggregate over `schema()`, grouped by `keys` with the distinct arguments `args`.
fn aggregate_spec(
    backend: &Arc<MemoryBackend>,
    keys: Vec<usize>,
    args: Vec<usize>,
) -> Result<StreamDistinctSpec> {
    let plan = StreamDistinctPlan {
        input: Box::new(PhysNode::Range(RangeNode {
            start: 0,
            end: 1,
            step: 1,
            num_slices: None,
            output: krishiv_plan::AttrId(0),
        })),
        operator_id: OperatorId(3),
        keys,
        args,
    };
    let layout = test_layout(&lower::distinct_state_names(&plan, &schema())?);
    lower::distinct_spec(
        &plan,
        schema(),
        LateRetraction::Error,
        Arc::clone(backend) as Arc<dyn StateBackend>,
        layout,
        None,
    )
}

/// The key groups that hold a row after an epoch of `changes`.
async fn state_groups(spec: StreamDistinctSpec, changes: &[Change]) -> Vec<u32> {
    let mut run = Run::new(spec).await;
    run.epoch(&[changes], BarrierKind::EpochOnly, &mut Sink::new())
        .await
        .expect("an epoch");
    let task = task_of(&mut run.local).expect("the task");
    let mut held = Vec::new();
    for group in 0..KEY_GROUPS {
        let key_group = KeyGroup::new(group).expect("a key group");
        let entries = task.rows.rows.entries(&*task.handle, &[], key_group).await;
        if !entries.expect("the entries").is_empty() {
            held.push(group);
        }
    }
    held
}

#[tokio::test]
async fn a_distinct_aggregate_emits_its_key_then_its_arguments() {
    let backend = Arc::new(MemoryBackend::default());
    // Grouped by `b`, so the output's columns are the input's swapped.
    let spec = aggregate_spec(&backend, vec![1], vec![0]).expect("a spec");
    let mut run = Run::new(spec).await;
    assert_eq!(run.op.schema().field(0).name(), "b");
    assert_eq!(run.op.schema().field(1).name(), "a");
    let mut sink = Sink::new();
    let changes: &[Change] = &[X, X, (Some("y"), Some("1"), 1), (None, Some("1"), 1)];
    let (out, _) = run
        .epoch(&[changes], BarrierKind::Checkpoint, &mut sink)
        .await
        .expect("epoch 1");
    assert_eq!(out, [1, 1, 1]);
    let one = || Some("1".to_owned());
    assert_eq!(
        sink,
        Sink::from([
            ((one(), None), 1),
            ((one(), Some("x".to_owned())), 1),
            ((one(), Some("y".to_owned())), 1),
        ])
    );
    let (out, _) = run
        .epoch(&[&[NOT_X, NOT_X]], BarrierKind::EpochOnly, &mut sink)
        .await
        .expect("epoch 2");
    assert_eq!(out, [-1]);
}

#[tokio::test]
async fn a_distinct_aggregates_state_is_in_its_group_keys_key_group() {
    let backend = Arc::new(MemoryBackend::default());
    let changes = ["p", "q", "r", "s", "t", "u"].map(|arg| (Some(arg), Some("1"), 1));

    let key: ArrayRef = Arc::new(StringArray::from(vec!["1"]));
    let group = NormKeyEncoder::new(&[DataType::String])
        .and_then(|encoder| encoder.key_groups(&[key], 1))
        .expect("a key group")[0];
    let spec = aggregate_spec(&backend, vec![1], vec![0]).expect("a spec");
    assert_eq!(state_groups(spec, &changes).await, [u32::from(group)]);

    // A global aggregate has no key: every row is in the key group of the empty key.
    let mut run = Run::new(aggregate_spec(&backend, Vec::new(), vec![0]).expect("a spec")).await;
    assert_eq!(run.op.schema().fields().len(), 1);
    let task = task_of(&mut run.local).expect("the task");
    task.rows.epoch = Some(EpochId(1));
    run.op.hold(&batch(&changes), &mut task.rows).expect("held");
    let evaluated = run.op.evaluate(&*task.handle, &mut task.rows).await;
    let Evaluated::Done(Some(output)) = evaluated.expect("an epoch") else {
        panic!("no rows");
    };
    assert_eq!(output.num_rows(), changes.len());
    let empty_key = KeyGroup::new(579).expect("a key group");
    let entries = task.rows.rows.entries(&*task.handle, &[], empty_key).await;
    assert_eq!(entries.expect("the entries").len(), changes.len());
}

#[test]
fn a_plan_the_operator_cannot_run_is_refused() {
    let backend = Arc::new(MemoryBackend::default());
    aggregate_spec(&backend, vec![1], Vec::new()).expect_err("no arguments and not every column");
    aggregate_spec(&backend, vec![0], vec![2]).expect_err("a column the input does not have");
    let whole = aggregate_spec(&backend, vec![0, 1], Vec::new()).expect("a whole row");
    assert_eq!((whole.columns, whole.group_columns), (vec![0, 1], 2));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Whatever the epochs and barrier kinds, the sink holds each row with a positive count once.
    #[test]
    fn the_sink_holds_the_distinct_rows(
        epochs in prop::collection::vec(
            (prop::collection::vec((0..3_usize, any::<bool>()), 0..12), any::<bool>()),
            1..6,
        )
    ) {
        const ROWS: [Option<&str>; 3] = [None, Some(""), Some("y")];
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
        runtime.block_on(async {
            let backend = Arc::new(MemoryBackend::default());
            let mut run = Run::new(spec(&backend)).await;
            let mut sink = Sink::new();
            let mut counts = [0_i64; 3];
            for (changes, checkpoint) in epochs {
                // Retract only what is there once the epoch is consolidated.
                let changes: Vec<Change> = changes
                    .into_iter()
                    .map(|(row, insert)| {
                        let weight = if insert || counts[row] <= 0 { 1 } else { -1 };
                        counts[row] += weight;
                        (ROWS[row], None, weight)
                    })
                    .collect();
                let kind = if checkpoint { BarrierKind::Checkpoint } else { BarrierKind::EpochOnly };
                run.epoch(&[&changes], kind, &mut sink).await.expect("an epoch");
                let expected: Sink = ROWS
                    .iter()
                    .zip(counts)
                    .filter(|(_, count)| *count > 0)
                    .map(|(row, _)| ((row.map(str::to_owned), None), 1))
                    .collect();
                assert_eq!(sink, expected);
            }
        });
    }
}

/// Every spelling of a collated key is a stored variant; loading them is charged to the pool. A restored task
/// with a limited pool is asked for one row of the key: with many committed spellings the load is refused, and
/// with few the same row goes through.
#[tokio::test]
async fn loading_a_keys_variants_is_charged_to_the_pool() {
    let ty = "string collate utf8_lcase"
        .parse::<krishiv_types::DataType>()
        .expect("a type");
    let schema = Arc::new(Schema::new(vec![ty.to_arrow_field("a", true)]));
    let names = StreamDistinct::state_names(StateOperatorId(3), &[ty]).expect("the names");
    let delta = |values: Vec<String>| {
        let weights = Int64Array::from(vec![1; values.len()]);
        let data = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(arrow_array::StringViewArray::from_iter_values(
                values,
            ))],
        )
        .expect("a batch");
        Batch::with_weights(data, Weights::Column(weights)).expect("a delta")
    };
    let spelling = |n: u32| -> String {
        (0..14)
            .map(|bit| if n & (1 << bit) == 0 { 'a' } else { 'A' })
            .collect()
    };
    for (stored, fits) in [(16_u32, true), (16_384, false)] {
        let backend = Arc::new(MemoryBackend::default());
        let mut snapshots = Vec::new();
        // The first task commits the spellings with no limit; the second restores them under one.
        for (epoch, limit, values) in [
            (1, None, (0..stored).map(spelling).collect::<Vec<_>>()),
            (2, Some(256 * 1024), vec![spelling(0)]),
        ] {
            let op = StreamDistinct::new(StreamDistinctSpec {
                schema: Arc::clone(&schema),
                columns: vec![0],
                group_columns: 1,
                layout: test_layout(&names),
                restore: RestoreFrom::for_tests(&std::mem::take(&mut snapshots)),
                ..spec(&backend)
            })
            .expect("an operator");
            let mut local = op.local_state(&context(limit)).await.expect("a task");
            let start = EpochContext {
                epoch: EpochId(epoch),
                batch_timestamp_us: 0,
                watermark: WatermarkView {
                    for_late_events_us: i64::MIN,
                    for_eviction_us: i64::MIN,
                },
            };
            op.emit(&EmitTrigger::EpochStart(Arc::new(start)), &mut local)
                .await
                .expect("an epoch");
            let step = op.process(0, &delta(values), &mut local).expect("a step");
            assert!(!matches!(step, OperatorOutput::NeedMemory { .. }));
            let barrier = EmitTrigger::Barrier(BarrierFrame {
                epoch: EpochId(epoch),
                kind: BarrierKind::Checkpoint,
            });
            loop {
                match op.emit(&barrier, &mut local).await.expect("a step") {
                    EmitStep::Done(done) => {
                        assert!(limit.is_none() || fits, "{stored} spellings fit");
                        snapshots = done.expect("snapshots");
                        break;
                    }
                    EmitStep::NeedMemory { .. } => {
                        assert!(limit.is_some() && !fits, "{stored} spellings refused");
                        break;
                    }
                    EmitStep::Continue | EmitStep::Batch(_) => {}
                }
            }
        }
    }
}

/// What evaluating an epoch's Δ builds is charged before it is built: a Δ whose held batches and joined columns
/// fit the pool, but whose encoded rows do not, is refused, though it would change one row only.
#[tokio::test]
async fn evaluation_scratch_is_charged_to_the_pool() {
    let changes = vec![(Some("x"), Some("y"), 1); 4096];
    for (limit, fits) in [(None, true), (Some(256 * 1024), false)] {
        let op = StreamDistinct::new(spec(&Arc::default())).expect("an operator");
        let mut local = op.local_state(&context(limit)).await.expect("a task");
        let context = EpochContext {
            epoch: EpochId(1),
            batch_timestamp_us: 0,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
        };
        op.emit(&EmitTrigger::EpochStart(Arc::new(context)), &mut local)
            .await
            .expect("an epoch");
        let step = op.process(0, &batch(&changes), &mut local).expect("a step");
        assert!(!matches!(step, OperatorOutput::NeedMemory { .. }));
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(1),
            kind: BarrierKind::EpochOnly,
        });
        let step = op.emit(&barrier, &mut local).await.expect("a step");
        assert_eq!(
            !matches!(step, EmitStep::NeedMemory { .. }),
            fits,
            "{limit:?}"
        );
    }
}

/// The keys of each `multi_get`.
type Reads = Arc<Mutex<Vec<usize>>>;

/// A memory backend that records its point reads.
#[derive(Debug, Default)]
struct Recording {
    inner: MemoryBackend,
    reads: Reads,
}

struct RecordingHandle {
    inner: Box<dyn StateHandle>,
    reads: Reads,
}

impl StateBackend for Recording {
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        generation: u32,
        groups: Range<u32>,
        slots: &'a StateSlots,
        from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        Box::pin(async move {
            let inner = self.inner.open(ns, generation, groups, slots, from).await?;
            let reads = Arc::clone(&self.reads);
            Ok(Box::new(RecordingHandle { inner, reads }) as Box<dyn StateHandle>)
        })
    }

    fn verify<'a>(
        &'a self,
        snapshot: &'a StateSnapshot,
        depth: VerifyDepth,
    ) -> BoxFuture<'a, std::result::Result<(), VerifyError>> {
        self.inner.verify(snapshot, depth)
    }

    fn sweep<'a>(
        &'a self,
        generation: u32,
        retained: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<SweepReport>> {
        self.inner.sweep(generation, retained)
    }
}

impl StateHandle for RecordingHandle {
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        self.reads.lock().expect("reads").push(keys.len());
        self.inner.multi_get(keys, at)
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

/// Representatives are read in slices whose size is charged before the read, and a new key reads none.
#[tokio::test]
async fn representatives_are_read_in_charged_slices() {
    let values: Vec<&'static str> = (0..200).map(|n| &*format!("{n:0>1024}").leak()).collect();
    let changes: Vec<Change> = values.iter().map(|&v| (Some(v), None, 1)).collect();
    let backend = Arc::new(Recording::default());
    let reads = Arc::clone(&backend.reads);
    let spec = StreamDistinctSpec {
        backend: backend as Arc<dyn StateBackend>,
        ..spec(&Arc::default())
    };
    let mut run = Run::new(spec).await;
    let mut sink = Sink::new();
    run.epoch(&[&changes], BarrierKind::Checkpoint, &mut sink)
        .await
        .expect("an epoch");
    assert!(reads.lock().expect("reads").is_empty(), "{reads:?}");
    run.epoch(&[&changes], BarrierKind::Checkpoint, &mut sink)
        .await
        .expect("an epoch");
    let reads = reads.lock().expect("reads").clone();
    assert_eq!(reads.iter().sum::<usize>(), values.len(), "{reads:?}");
    // A slice is 64 KiB, and each key here takes more than 2 KiB of it.
    assert!(
        reads.len() > 1 && reads.iter().all(|&n| n <= 32),
        "{reads:?}"
    );
    assert_eq!(sink.len(), values.len());
}

/// A damaged weight, spelling or representative fails the epoch that reads it.
#[tokio::test]
async fn damaged_state_is_refused() {
    let class = ErrorClass::KrishivIvmStateCorrupt;
    crate::ivm_state::damage::refuses_damage(2, class, async |backend| {
        let mut run = Run::new(StreamDistinctSpec {
            backend,
            ..spec(&Arc::default())
        })
        .await;
        let mut sink = Sink::new();
        let kind = BarrierKind::Checkpoint;
        run.epoch(&[&[X]], kind, &mut sink).await?;
        run.epoch(&[&[NOT_X]], kind, &mut sink).await.map(drop)
    })
    .await;
}
