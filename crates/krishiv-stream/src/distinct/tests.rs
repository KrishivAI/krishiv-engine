// SPDX-License-Identifier: Apache-2.0
//! The distinct over barriers, checkpoints, restores and a full pool, and against a reference.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Mutex;

use arrow_array::StringArray;
use arrow_array::cast::AsArray;
use arrow_schema::{Field, Schema};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::ErrorClass;
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::{
    MemoryBackend, StateHandle, StateNamespace, SweepReport, VerifyDepth, VerifyError,
};
use krishiv_types::stream::{EpochContext, TaskId, WatermarkView};
use proptest::prelude::*;

use super::*;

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
    StreamDistinctSpec {
        operator: StateOperatorId(3),
        schema: schema(),
        late: LateRetraction::Error,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        restore: Vec::new(),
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
        let op = StreamDistinct::new(spec).expect("an operator");
        let local = op.local_state(&context(None)).await.expect("a task");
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
    assert_eq!(run.op.late_dropped(&mut run.local).expect("the task"), 1);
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
    assert_eq!(snapshots.len(), 2);

    let mut run = {
        let mut restored = Run::new(StreamDistinctSpec {
            restore: snapshots,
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
                restore: std::mem::take(&mut snapshots),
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
        from: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        Box::pin(async move {
            let inner = self.inner.open(ns, generation, groups, from).await?;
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
