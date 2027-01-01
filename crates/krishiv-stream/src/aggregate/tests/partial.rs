// SPDX-License-Identifier: Apache-2.0
//! Two steps with an exchange between them give what one step gives, and the exchange moves a group once per task and
//! epoch.

use super::*;
use crate::aggregate::partial::StreamPartialAggregate;
use krishiv_types::batch::Weights;

/// One task of the partial operator.
struct Partial {
    op: StreamPartialAggregate,
    local: LocalState,
}

impl Partial {
    async fn new(spec: &StreamAggregateSpec, memory: Option<usize>) -> Self {
        let op = StreamPartialAggregate::new(spec.aggregate.clone()).expect("an operator");
        let local = (op.local_state(&context(memory, 0..KEY_GROUPS)).await).expect("a task");
        Self { op, local }
    }

    /// The state rows `trigger` gives; `None` when the pool is too small for them.
    async fn emit(&mut self, trigger: EmitTrigger) -> Option<Vec<RecordBatch>> {
        let mut out = Vec::new();
        loop {
            match (self.op.emit(&trigger, &mut self.local).await).expect("a step") {
                EmitStep::Batch(batch) => out.push(batch.data().clone()),
                EmitStep::Continue => {}
                EmitStep::NeedMemory { .. } => return None,
                EmitStep::Done(snapshots) => {
                    assert!(snapshots.is_none(), "a partial aggregate has no state");
                    return Some(out);
                }
            }
        }
    }

    async fn begin(&mut self, epoch: u64) {
        let watermark = WatermarkView {
            for_late_events_us: i64::MIN,
            for_eviction_us: i64::MIN,
        };
        let epoch = EpochContext {
            epoch: EpochId(epoch),
            batch_timestamp_us: 0,
            watermark,
        };
        let out = self.emit(EmitTrigger::EpochStart(Arc::new(epoch))).await;
        assert_eq!(out, Some(Vec::new()));
    }

    /// The state rows that left before `batch` was taken; `None` when the pool is too small for it.
    fn push(&mut self, batch: RecordBatch) -> Option<Vec<RecordBatch>> {
        let batch = Batch::new(batch);
        let mut out = Vec::new();
        loop {
            match (self.op.process(0, &batch, &mut self.local)).expect("a processed batch") {
                OperatorOutput::HaveMoreOutput(states) => out.push(states.data().clone()),
                OperatorOutput::NeedMoreInput(None) => return Some(out),
                OperatorOutput::NeedMemory { .. } => return None,
                _ => panic!("a partial aggregate gives its rows before it takes the batch"),
            }
        }
    }

    async fn barrier(&mut self, epoch: u64) -> Option<Vec<RecordBatch>> {
        let frame = BarrierFrame {
            epoch: EpochId(epoch),
            kind: BarrierKind::EpochOnly,
        };
        self.emit(EmitTrigger::Barrier(frame)).await
    }
}

fn merging(spec: StreamAggregateSpec) -> StreamAggregateSpec {
    StreamAggregateSpec {
        input: StreamAggregateInput::States,
        ..spec
    }
}

/// `tasks` partial tasks and the task that merges their rows.
struct TwoSteps {
    partials: Vec<Partial>,
    merge: Run,
}

impl TwoSteps {
    async fn new(spec: StreamAggregateSpec, tasks: usize) -> Self {
        let mut partials = Vec::new();
        for _ in 0..tasks {
            partials.push(Partial::new(&spec, None).await);
        }
        let merge = Run::new(merging(spec)).await;
        Self { partials, merge }
    }

    async fn begin(&mut self) {
        self.merge.begin().await;
        for partial in &mut self.partials {
            partial.begin(self.merge.epoch).await;
        }
    }

    /// Gives the rows of `batch`, a few at a time, to one partial task after the other.
    fn push(&mut self, batch: &RecordBatch) {
        let tasks = self.partials.len();
        for (at, start) in (0..batch.num_rows()).step_by(3).enumerate() {
            let rows = batch.slice(start, 3.min(batch.num_rows() - start));
            let early = self.partials[at % tasks].push(rows);
            assert_eq!(early, Some(Vec::new()), "the pool has no limit");
        }
    }

    async fn barrier(&mut self, kind: BarrierKind) -> Emitted {
        for partial in &mut self.partials {
            let states = partial.barrier(self.merge.epoch).await;
            for batch in states.expect("the pool has no limit") {
                self.merge.push(batch).await;
            }
        }
        self.merge.barrier(kind).await
    }
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime")
        .block_on(future)
}

/// An epoch's rows, and whether it ends in a checkpoint.
type Epochs = Vec<(Vec<(Option<u8>, Option<i32>)>, bool)>;

fn epochs() -> impl Strategy<Value = Epochs> {
    let row = (
        proptest::option::weighted(0.9, 0_u8..4),
        proptest::option::weighted(0.8, -50_i32..50),
    );
    prop::collection::vec((prop::collection::vec(row, 0..25), any::<bool>()), 1..6)
}

fn kind_of(checkpoint: bool) -> BarrierKind {
    if checkpoint {
        BarrierKind::Checkpoint
    } else {
        BarrierKind::EpochOnly
    }
}

async fn check(keyed: bool, output: StreamAggregateOutput, tasks: usize, epochs: &Epochs) {
    let new = || spec(&Arc::new(MemoryBackend::new()), keyed, output);
    let mut direct = Run::new(new()).await;
    let mut two = TwoSteps::new(new(), tasks).await;
    for (input, checkpoint) in epochs {
        let names: Vec<_> = (input.iter().map(|row| row.0.map(|k| format!("k{k}")))).collect();
        let input: Vec<Row<'_>> = (names.iter().zip(input))
            .map(|(name, row)| (name.as_deref(), row.1))
            .collect();
        let batch = rows(&input);
        direct.begin().await;
        two.begin().await;
        // An empty batch would touch the one group of an aggregate without keys; the partial step sends none on.
        if batch.num_rows() > 0 {
            direct.push(batch.clone()).await;
        }
        two.push(&batch);
        let expected = direct.barrier(kind_of(*checkpoint)).await;
        let found = two.barrier(kind_of(*checkpoint)).await;
        assert_eq!(json_rows(&found.batches), json_rows(&expected.batches));
        assert_eq!(two.merge.entries().await, direct.entries().await);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn two_steps_give_what_one_gives(
        keyed in any::<bool>(),
        complete in any::<bool>(),
        tasks in 1_usize..4,
        epochs in epochs(),
    ) {
        block_on(check(keyed, if complete { Complete } else { Update }, tasks, &epochs));
    }
}

/// Nine of ten rows have one key: each task sends it once an epoch, and every other group at most once.
#[tokio::test]
async fn a_hot_key_crosses_the_exchange_once_per_task_and_epoch() {
    const ROWS: usize = 10_000;
    const TASKS: usize = 4;
    let names: Vec<String> = (0..ROWS)
        .map(|i| {
            if i % 10 == 0 {
                format!("k{}", i / 10 % 50)
            } else {
                "hot".to_owned()
            }
        })
        .collect();
    let spec = spec(&Arc::new(MemoryBackend::new()), true, Update);
    let mut two = TwoSteps::new(spec, TASKS).await;
    for epoch in 1..=2_i64 {
        two.begin().await;
        for (at, names) in names.chunks(500).enumerate() {
            let input: Vec<Row<'_>> = names.iter().map(|k| (Some(k.as_str()), Some(1))).collect();
            let early = two.partials[at % TASKS].push(rows(&input));
            assert_eq!(early, Some(Vec::new()));
        }
        for partial in &mut two.partials {
            let states = (partial.barrier(two.merge.epoch).await).expect("the pool has no limit");
            let mut seen = BTreeSet::new();
            for batch in states {
                for row in 0..batch.num_rows() {
                    let key = cell(batch.column(0), row).to_string();
                    assert!(seen.insert(key.clone()), "{key} twice from one task");
                }
                two.merge.push(batch).await;
            }
            assert!(seen.contains("\"hot\""));
            assert!(seen.len() <= 51);
        }
        let out = json_rows(&two.merge.barrier(BarrierKind::EpochOnly).await.batches);
        assert_eq!(out.len(), 51);
        let hot = out.iter().find(|row| row["k"] == "hot").expect("the key");
        assert_eq!(hot["c"], 9_000 * epoch);
        assert_eq!(hot["s"], 9_000 * epoch);
    }
}

/// An epoch of `input` through one partial task with `memory`: what left before the barrier and at it.
async fn epoch_within(
    spec: &StreamAggregateSpec,
    memory: usize,
    input: &[Row<'_>],
) -> Option<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let mut partial = Partial::new(spec, Some(memory)).await;
    partial.begin(1).await;
    let mut early = Vec::new();
    for input in input.chunks(1_000) {
        early.extend(partial.push(rows(input))?);
    }
    let last = partial.barrier(1).await?;
    let task = partial
        .local
        .downcast_mut::<crate::aggregate::partial::Task>();
    let task = task.expect("the task");
    assert_eq!(task.memory.memory.size(), 0);
    Some((early, last))
}

/// In the smallest pool that takes the batches at all, groups leave before the barrier and the result is the same.
#[tokio::test]
async fn groups_leave_early_when_memory_is_short() {
    let names: Vec<String> = (0..60_000).map(|i| format!("k{}", i % 30_000)).collect();
    let input: Vec<Row<'_>> = names.iter().map(|k| (Some(k.as_str()), Some(1))).collect();
    let spec = spec(&Arc::new(MemoryBackend::new()), true, Update);
    let mut found = None;
    for shift in 16..26 {
        found = epoch_within(&spec, 1 << shift, &input).await;
        if found.is_some() {
            break;
        }
    }
    let (early, last) = found.expect("a pool that is large enough");
    assert!(!early.is_empty(), "no group left before the barrier");
    assert!((early.iter().chain(&last)).all(|batch| (1..=OUTPUT_ROWS).contains(&batch.num_rows())));
    let mut merge = Run::new(merging(spec)).await;
    merge.begin().await;
    for batch in early.into_iter().chain(last) {
        merge.push(batch).await;
    }
    let out = json_rows(&merge.barrier(BarrierKind::EpochOnly).await.batches);
    assert_eq!(out.len(), 30_000);
    assert!(out.iter().all(|row| row["c"] == 2 && row["s"] == 2));
}

/// The one row of an aggregate without keys comes from the merging task when there was no input.
#[tokio::test]
async fn without_input_no_state_row_is_sent() {
    for keyed in [true, false] {
        let spec = spec(&Arc::new(MemoryBackend::new()), keyed, Update);
        let mut partial = Partial::new(&spec, None).await;
        for epoch in 1..3 {
            partial.begin(epoch).await;
            assert_eq!(partial.push(rows(&[])), Some(Vec::new()));
            assert_eq!(partial.barrier(epoch).await, Some(Vec::new()));
        }
    }
}

/// The state is the same with one step and with two, so a restart may change between them.
#[tokio::test]
async fn a_restart_changes_between_one_step_and_two() {
    let backend = Arc::new(MemoryBackend::new());
    let input = rows(&[
        (Some("a"), Some(2)),
        (Some("b"), None),
        (Some("a"), Some(3)),
    ]);
    let one = spec(&backend, true, Complete);
    let mut restore = Vec::new();
    for epoch in 1..=4_u64 {
        let spec = StreamAggregateSpec {
            restore: RestoreFrom::for_tests(&restore),
            ..one.clone()
        };
        let out = if epoch % 2 == 1 {
            let mut run = Run::new(spec).await;
            run.epoch = epoch - 1;
            run.begin().await;
            run.push(input.clone()).await;
            run.barrier(BarrierKind::Checkpoint).await
        } else {
            let mut two = TwoSteps::new(spec, 2).await;
            two.merge.epoch = epoch - 1;
            two.begin().await;
            two.push(&input);
            two.barrier(BarrierKind::Checkpoint).await
        };
        let expected = vec![
            json!({"k": "a", "c": 2 * epoch, "s": 5 * epoch}),
            json!({"k": "b", "c": epoch}),
        ];
        assert_eq!(json_rows(&out.batches), normal(expected));
        restore = out.snapshots.expect("snapshots");
    }
}

#[tokio::test]
async fn a_batch_of_another_shape_or_outside_an_epoch_is_refused() {
    let spec = spec(&Arc::new(MemoryBackend::new()), true, Update);
    let mut partial = Partial::new(&spec, None).await;
    let batch = Batch::new(rows(&[(Some("a"), Some(1))]));
    assert!(partial.op.process(0, &batch, &mut partial.local).is_err());
    partial.begin(1).await;
    let narrow = Batch::new(batch.data().project(&[0]).expect("a column"));
    assert!(partial.op.process(0, &narrow, &mut partial.local).is_err());
    let twice = Weights::Const(2);
    let weighted = Batch::with_weights(batch.data().clone(), twice).expect("a batch");
    let refused = partial.op.process(0, &weighted, &mut partial.local);
    assert!(refused.is_err());
    let frame = BarrierFrame {
        epoch: EpochId(2),
        kind: BarrierKind::EpochOnly,
    };
    let barrier = EmitTrigger::Barrier(frame);
    assert!((partial.op.emit(&barrier, &mut partial.local).await).is_err());
}
