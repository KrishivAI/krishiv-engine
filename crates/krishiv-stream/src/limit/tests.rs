// SPDX-License-Identifier: Apache-2.0
//! The limit over batches, barriers, restores and more tasks.

use std::collections::BTreeMap;
use std::ops::Range;

use crate::state_layout::RestoreFrom;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{Field, Schema};
use krishiv_exec::testing::standalone_task_context;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::MemoryBackend;
use krishiv_state::StateSnapshot;
use krishiv_types::stream::{EpochContext, QueryId, TaskId, WatermarkView};
use proptest::prelude::*;

use super::*;

mod goldens;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "v",
        arrow_schema::DataType::Int64,
        true,
    )]))
}

fn numbers(values: Range<i64>) -> RecordBatch {
    let column = Arc::new(Int64Array::from_iter_values(values));
    RecordBatch::try_new(schema(), vec![column]).expect("a batch")
}

fn spec(backend: &Arc<MemoryBackend>, limit: u64) -> StreamLimitSpec {
    StreamLimitSpec {
        operator: StateOperatorId(4),
        schema: schema(),
        limit,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: OperatorLayout::assign([STATE_NAME], &BTreeMap::new(), &mut 6).expect("a slot"),
        restore: None,
    }
}

fn context(key_groups: Range<u32>) -> StreamTaskContext {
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
        exec: standalone_task_context().expect("a task context"),
    }
}

/// One task of the operator, driven epoch by epoch.
struct Run {
    op: StreamLimit,
    local: LocalState,
    epoch: u64,
}

impl Run {
    async fn new(spec: StreamLimitSpec) -> Self {
        Self::with(spec, 0..KEY_GROUPS).await
    }

    async fn with(spec: StreamLimitSpec, groups: Range<u32>) -> Self {
        let op = StreamLimit::new(spec);
        let local = op.local_state(&context(groups)).await.expect("a task");
        Self {
            op,
            local,
            epoch: 0,
        }
    }

    fn task(&mut self) -> &mut LimitTask {
        task_of(&mut self.local).expect("the task")
    }

    async fn begin(&mut self) {
        self.epoch += 1;
        let epoch = EpochContext {
            epoch: EpochId(self.epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
        };
        let trigger = EmitTrigger::EpochStart(Arc::new(epoch));
        let step = self.op.emit(&trigger, &mut self.local).await;
        assert!(matches!(step, Ok(EmitStep::Done(None))));
    }

    fn try_push(&mut self, batch: RecordBatch) -> Result<OperatorOutput> {
        self.op.process(0, &Batch::new(batch), &mut self.local)
    }

    fn push_batch(&mut self, batch: RecordBatch) -> Option<RecordBatch> {
        match self.try_push(batch).expect("a processed batch") {
            OperatorOutput::NeedMoreInput(out) => out.map(|batch| batch.data().clone()),
            _ => panic!("the operator wants something else"),
        }
    }

    /// The numbers that passed.
    fn push(&mut self, values: Range<i64>) -> Vec<i64> {
        self.push_batch(numbers(values))
            .map_or_else(Vec::new, |batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .to_vec()
            })
    }

    async fn try_barrier(&mut self, epoch: u64, kind: BarrierKind) -> Result<EmitStep> {
        let frame = BarrierFrame {
            epoch: EpochId(epoch),
            kind,
        };
        let trigger = EmitTrigger::Barrier(frame);
        self.op.emit(&trigger, &mut self.local).await
    }

    async fn barrier(&mut self, kind: BarrierKind) -> Option<Vec<StateSnapshot>> {
        match self.try_barrier(self.epoch, kind).await.expect("a barrier") {
            EmitStep::Done(snapshots) => snapshots,
            _ => panic!("a limit emits nothing at a barrier"),
        }
    }

    async fn checkpoint(&mut self) -> Vec<StateSnapshot> {
        self.barrier(BarrierKind::Checkpoint)
            .await
            .expect("snapshots")
    }

    /// The count the last checkpoint wrote.
    async fn committed(&mut self) -> Option<u64> {
        let (handle, place) = self.task().state.as_ref().expect("the owner's state");
        let key = count_key(place.slot).expect("a key");
        let found = handle
            .multi_get(&[KeyRef(&key)], LAST_COMMIT)
            .await
            .expect("a read");
        found[0]
            .as_ref()
            .map(|value| count_of(*place, value).expect("a count"))
    }
}

#[tokio::test]
async fn the_first_rows_pass_over_batches_and_barriers() {
    let mut run = Run::new(spec(&Arc::default(), 5)).await;
    run.begin().await;
    assert_eq!(run.push(0..2), [0, 1]);
    assert!(run.push(0..0).is_empty());
    assert_eq!(run.barrier(BarrierKind::EpochOnly).await, None);
    assert_eq!(
        run.committed().await,
        None,
        "an epoch barrier writes nothing"
    );
    run.begin().await;
    assert_eq!(run.push(2..4), [2, 3]);
    assert_eq!(run.checkpoint().await.len(), 1);
    assert_eq!(run.committed().await, Some(4));
    run.begin().await;
    assert_eq!(run.push(4..9), [4]);
    assert!(run.push(9..12).is_empty());
    run.checkpoint().await;
    assert_eq!(run.committed().await, Some(5));
    // Barriers still pass once the limit is reached.
    run.begin().await;
    assert!(run.push(12..14).is_empty());
    assert_eq!(run.checkpoint().await.len(), 1);
    assert_eq!(run.committed().await, Some(5));
}

#[tokio::test]
async fn a_limit_of_zero_passes_nothing_and_stores_nothing() {
    let mut run = Run::new(spec(&Arc::default(), 0)).await;
    run.begin().await;
    assert!(run.push(0..3).is_empty());
    run.checkpoint().await;
    assert_eq!(run.committed().await, None);
}

#[tokio::test]
async fn a_restart_goes_on_from_the_checkpoint_also_with_more_tasks() {
    let backend = Arc::default();
    let mut first = Run::new(spec(&backend, 5)).await;
    first.begin().await;
    assert_eq!(first.push(0..3), [0, 1, 2]);
    let restore = first.checkpoint().await;
    // Rows after the checkpoint are read again by the restarted query.
    first.begin().await;
    assert_eq!(first.push(3..5), [3, 4]);
    let restored = StreamLimitSpec {
        restore: RestoreFrom::for_tests(&restore),
        ..spec(&backend, 5)
    };
    let half = KEY_GROUPS / 2;
    assert!(EMPTY_KEY_GROUP < half);
    for owner in [0..KEY_GROUPS, 0..half] {
        let mut again = Run::with(restored.clone(), owner).await;
        again.epoch = 1;
        again.begin().await;
        assert_eq!(again.push(3..9), [3, 4]);
    }
    let mut other = Run::with(restored, half..KEY_GROUPS).await;
    other.epoch = 1;
    other.begin().await;
    assert!(other.push(0..0).is_empty());
    assert_eq!(other.checkpoint().await, []);
    assert!(
        other.try_push(numbers(0..1)).is_err(),
        "rows on a task without the count"
    );
}

#[tokio::test]
async fn a_smaller_limit_after_a_restart_passes_nothing_more() {
    let backend = Arc::default();
    let mut first = Run::new(spec(&backend, 5)).await;
    first.begin().await;
    assert_eq!(first.push(0..4).len(), 4);
    let restore = first.checkpoint().await;
    let mut again = Run::new(StreamLimitSpec {
        restore: RestoreFrom::for_tests(&restore),
        ..spec(&backend, 2)
    })
    .await;
    again.epoch = 1;
    again.begin().await;
    assert!(again.push(4..9).is_empty());
}

#[tokio::test]
async fn a_restore_without_the_count_is_an_error() {
    let backend = Arc::default();
    let mut first = Run::new(spec(&backend, 5)).await;
    first.begin().await;
    let mut restore = first.checkpoint().await;
    restore[0].namespace.operator = StateOperatorId(9);
    let op = StreamLimit::new(StreamLimitSpec {
        restore: RestoreFrom::for_tests(&restore),
        ..spec(&backend, 5)
    });
    let error = op.local_state(&context(0..KEY_GROUPS)).await.err();
    let error = error.expect("a refused restore").to_string();
    assert!(error.contains("no snapshot"), "{error}");
}

#[tokio::test]
async fn calls_out_of_order_are_errors() {
    let mut run = Run::new(spec(&Arc::default(), 5)).await;
    assert!(run.try_push(numbers(0..1)).is_err(), "before an epoch");
    run.begin().await;
    let wrong = run.try_barrier(7, BarrierKind::Checkpoint).await;
    assert!(wrong.is_err(), "a barrier of another epoch");
    let mut foreign: LocalState = Box::new(0_u8);
    let batch = Batch::new(numbers(0..1));
    assert!(run.op.process(0, &batch, &mut foreign).is_err());
}

#[test]
fn a_count_reads_back_and_a_damaged_one_is_an_error() {
    let layout = spec(&Arc::default(), 5).layout;
    let place = layout.place(STATE_NAME).expect("a place");
    for count in [0, 1, u64::MAX] {
        let read = count_of(place, &count_value(place, count));
        assert_eq!(read.expect("a count"), count);
    }
    let value = count_value(place, 5).to_vec();
    let longer = [&value[..], &[0]].concat();
    let with_ttl = [&[1], &value[1..]].concat();
    let shorter = &value[..value.len() - 1];
    for damaged in [
        &[][..],
        &value[..1],
        &value[..3],
        shorter,
        &longer,
        &with_ttl,
    ] {
        assert!(count_of(place, damaged).is_err(), "{damaged:?}");
    }
}

proptest! {
    /// Batches, epoch barriers, checkpoints and restarts from the last checkpoint: what a reader sees is the first rows.
    #[test]
    fn any_run_passes_the_first_rows(
        limit in 0_u64..30,
        epochs in proptest::collection::vec(
            (proptest::collection::vec(0_i64..8, 0..4), any::<bool>(), any::<bool>()), 0..12),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
        runtime.block_on(async {
            let mut backend = Arc::default();
            let mut run = Run::new(spec(&backend, limit)).await;
            let mut saved = (Vec::new(), 0_i64, Vec::new(), 0_u64);
            let (mut seen, mut next) = (Vec::new(), 0_i64);
            for (batches, checkpoint, restart) in epochs {
                run.begin().await;
                for rows in batches {
                    seen.extend(run.push(next..next + rows));
                    next += rows;
                }
                if checkpoint {
                    saved = (run.checkpoint().await, next, seen.clone(), run.epoch);
                } else {
                    run.barrier(BarrierKind::EpochOnly).await;
                }
                let expected: Vec<i64> = (0..next).take(usize::try_from(limit).unwrap()).collect();
                prop_assert_eq!(&seen, &expected);
                if restart {
                    let restore = saved.0.clone();
                    // Without a checkpoint yet, the query starts anew.
                    if restore.is_empty() {
                        backend = Arc::default();
                    }
                    run = Run::new(StreamLimitSpec { restore: RestoreFrom::for_tests(&restore), ..spec(&backend, limit) }).await;
                    (next, seen, run.epoch) = (saved.1, saved.2.clone(), saved.3);
                }
            }
            Ok(())
        })?;
    }
}
