// SPDX-License-Identifier: Apache-2.0
//! The top-N over batches, barriers, restores and more tasks, against a reference model.

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, TimestampMicrosecondType};
use arrow_array::{Array, Float64Array, Int32Array, TimestampMicrosecondArray};
use arrow_schema::{Field, Schema, TimeUnit};
use krishiv_common::error::ErrorClass;
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::key_group_range;
use krishiv_state::{MemoryBackend, StateSlot, StateSnapshot, ValueSchemaId};
use krishiv_types::stream::{EpochContext, TaskId};
use proptest::prelude::*;

use super::*;
use crate::state_layout::{RestoreFrom, test_layout};

/// Where [`spec`] puts the rows.
const PLACE: StatePlace = StatePlace {
    slot: StateSlot(6),
    value_schema: ValueSchemaId(0),
};

/// A row of the tests: partition, event time in microseconds, index into [`PALETTE`], value.
type Row = (Option<i32>, Option<i64>, usize, i32);
/// Rows and how often each is there.
type Bag = BTreeMap<Row, i64>;

/// The order values, each with its place in Spark's order (`-0.0` equals `0.0`, NaN is the largest),
/// written out so that the model does not use the encoder it checks.
const PALETTE: [(Option<f64>, i64); 7] = [
    (None, 0),
    (Some(f64::NEG_INFINITY), 1),
    (Some(-1.0), 2),
    (Some(-0.0), 3),
    (Some(0.0), 3),
    (Some(2.5), 4),
    (Some(f64::NAN), 5),
];
const ZERO: usize = 4;
const TWO: usize = 5;

fn schema() -> SchemaRef {
    let time = arrow_schema::DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("p", arrow_schema::DataType::Int32, true),
        Field::new("t", time, true),
        Field::new("o", arrow_schema::DataType::Float64, true),
        Field::new("v", arrow_schema::DataType::Int32, false),
    ]))
}

fn batch(rows: &[(Row, i64)]) -> Batch {
    let times: TimestampMicrosecondArray = rows.iter().map(|(r, _)| r.1).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|(r, _)| r.0).collect::<Int32Array>()),
        Arc::new(times.with_timezone("UTC")),
        Arc::new(
            rows.iter()
                .map(|(r, _)| PALETTE[r.2].0)
                .collect::<Float64Array>(),
        ),
        Arc::new(rows.iter().map(|(r, _)| Some(r.3)).collect::<Int32Array>()),
    ];
    let data = RecordBatch::try_new(schema(), columns).expect("a batch");
    let weights = rows.iter().map(|(_, w)| Some(*w)).collect();
    Batch::with_weights(data, Weights::Column(weights)).expect("a weighted batch")
}

/// Adds the rows of `out` to `bag`.
fn read(out: &Batch, bag: &mut Bag) {
    let data = out.data();
    let p = data.column(0).as_primitive::<Int32Type>();
    let t = data.column(1).as_primitive::<TimestampMicrosecondType>();
    let o = data.column(2).as_primitive::<Float64Type>();
    let v = data.column(3).as_primitive::<Int32Type>();
    for row in 0..data.num_rows() {
        let order = o.is_valid(row).then(|| o.value(row).to_bits());
        let order = PALETTE
            .iter()
            .position(|(value, _)| value.map(f64::to_bits) == order)
            .expect("a value of the palette");
        let key = (
            p.is_valid(row).then(|| p.value(row)),
            t.is_valid(row).then(|| t.value(row)),
            order,
            v.value(row),
        );
        let weight = match out.weights() {
            Weights::Const(weight) => *weight,
            Weights::Column(weights) => weights.value(row),
        };
        change(bag, key, weight);
    }
}

fn change(bag: &mut Bag, row: Row, weight: i64) {
    let copies = bag.entry(row).or_default();
    *copies += weight;
    if *copies == 0 {
        bag.remove(&row);
    }
}

fn part(ordinal: usize, data_type: DataType) -> DedupKeyPart {
    DedupKeyPart {
        ordinal,
        field: None,
        data_type,
    }
}

/// `ORDER BY o` with nulls first.
fn by_order() -> SortKey {
    SortKey {
        column: 2,
        descending: false,
        nulls_first: true,
    }
}

/// The spec of `function() OVER (PARTITION BY p[, t] ORDER BY o) <= limit`.
fn spec(
    backend: &Arc<MemoryBackend>,
    function: RankLike,
    limit: u64,
    timed: bool,
) -> StreamTopNSpec {
    let mut partition_by = vec![part(0, DataType::Integer)];
    if timed {
        partition_by.push(part(1, DataType::Timestamp));
    }
    StreamTopNSpec {
        operator: StateOperatorId(3),
        schema: schema(),
        partition_by,
        order_by: vec![by_order()],
        function,
        limit,
        retracts: false,
        time: timed.then_some(DedupTime {
            ordinal: 1,
            window: false,
        }),
        output: TopNOutput::Changelog,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: test_layout(&["topn_rows.k1"]),
        restore: None,
    }
}

fn context(memory: Option<usize>, key_groups: Range<u32>) -> StreamTaskContext {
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
        key_groups,
        released: crate::released::ReleasedThrough::default(),
        exec: exec.expect("a task context"),
    }
}

/// Every task of the operator, driven epoch by epoch.
struct Run {
    op: StreamTopN,
    tasks: Vec<(Range<u32>, LocalState)>,
    epoch: u64,
    /// The snapshots of the last checkpoint.
    saved: Vec<StateSnapshot>,
}

impl Run {
    async fn new(spec: StreamTopNSpec) -> Self {
        Self::with(spec, None, 1, 0).await
    }

    /// `tasks` tasks that go on after epoch `epoch`.
    async fn with(spec: StreamTopNSpec, memory: Option<usize>, tasks: u32, epoch: u64) -> Self {
        let op = StreamTopN::new(spec).expect("an operator");
        let mut locals = Vec::new();
        for task in 0..tasks {
            let groups = key_group_range(task, tasks);
            let local = op
                .local_state(&context(memory, groups.clone()))
                .await
                .expect("a task");
            locals.push((groups, local));
        }
        Self {
            op,
            tasks: locals,
            epoch,
            saved: Vec::new(),
        }
    }

    fn first(&mut self) -> &mut TopNTask {
        task_of(&mut self.tasks[0].1).expect("the task")
    }

    async fn begin(&mut self, late: i64, evict: i64) {
        self.epoch += 1;
        let trigger = EmitTrigger::EpochStart(Arc::new(EpochContext {
            epoch: EpochId(self.epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkView {
                for_late_events_us: late,
                for_eviction_us: evict,
            },
        }));
        for (_, local) in &mut self.tasks {
            self.op.emit(&trigger, local).await.expect("an epoch");
        }
    }

    /// Sends every row to the task that owns its partition.
    async fn try_push(&mut self, rows: &[(Row, i64)]) -> Result<()> {
        let all = batch(rows);
        let keys: Vec<ArrayRef> = self
            .op
            .spec
            .partition_by
            .iter()
            .map(|part| Arc::clone(all.data().column(part.ordinal)))
            .collect();
        let routes = self.op.partition.key_groups(&keys, rows.len())?;
        for (groups, local) in &mut self.tasks {
            let own: Vec<(Row, i64)> = rows
                .iter()
                .zip(&routes)
                .filter(|(_, group)| groups.contains(&u32::from(**group)))
                .map(|(row, _)| *row)
                .collect();
            let own = batch(&own);
            self.op.prefetch(0, &own, 1 << 20, local).await?;
            match self.op.process(0, &own, local)? {
                OperatorOutput::NeedMoreInput(None) => {}
                _ => panic!("a top-N answers at a barrier only"),
            }
        }
        Ok(())
    }

    async fn push(&mut self, rows: &[(Row, i64)]) {
        self.try_push(rows).await.expect("a processed batch");
    }

    /// One copy of each row.
    async fn insert(&mut self, rows: &[Row]) {
        let rows: Vec<(Row, i64)> = rows.iter().map(|row| (*row, 1)).collect();
        self.push(&rows).await;
    }

    async fn try_barrier(&mut self, kind: BarrierKind) -> Result<Bag> {
        let trigger = EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(self.epoch),
            kind,
        });
        let mut bag = Bag::new();
        if kind == BarrierKind::Checkpoint {
            self.saved.clear();
        }
        for (_, local) in &mut self.tasks {
            loop {
                match self.op.emit(&trigger, local).await? {
                    EmitStep::Batch(out) => read(&out, &mut bag),
                    EmitStep::Continue => {}
                    EmitStep::NeedMemory { .. } => panic!("a barrier without memory"),
                    EmitStep::Done(snapshots) => {
                        assert_eq!(snapshots.is_some(), kind == BarrierKind::Checkpoint);
                        self.saved.extend(snapshots.into_iter().flatten());
                        break;
                    }
                }
            }
            let task = task_of(local)?;
            assert!(task.touched.is_empty() && task.unsent.is_empty());
            assert_eq!(task.unsent_bytes, 0);
        }
        Ok(bag)
    }

    async fn barrier(&mut self, kind: BarrierKind) -> Bag {
        self.try_barrier(kind).await.expect("a barrier")
    }

    async fn checkpoint(&mut self) -> Bag {
        self.barrier(BarrierKind::Checkpoint).await
    }

    fn late(&mut self) -> u64 {
        self.tasks
            .iter_mut()
            .map(|(_, local)| task_of(local).expect("the task").counters.late)
            .sum()
    }

    /// The copies of all rows in the state.
    async fn copies(&mut self) -> i64 {
        let mut copies = 0;
        for (groups, local) in &mut self.tasks {
            let task = task_of(local).expect("the task");
            for group in groups.clone() {
                let from = slot_start(KeyGroup::new(group).expect("a group"), PLACE.slot);
                let mut to = from.to_vec();
                to.extend([0xff; 64]);
                let mut at = from.clone();
                loop {
                    let span = Span {
                        from: &at,
                        to: &to,
                        committed_from: &at,
                    };
                    let chunk = task
                        .overlay
                        .read(&*task.handle, LAST_COMMIT, span, 1 << 20)
                        .await
                        .expect("a chunk");
                    for (key, value) in &chunk.entries {
                        let entry = Entry::decode(PLACE, value).expect("an entry");
                        if split_key(key, &entry).expect("a key").tag == TAG_ROW {
                            copies += entry.copies;
                        }
                    }
                    match chunk.next {
                        Some(next) => at = next,
                        None => break,
                    }
                }
            }
        }
        copies
    }
}

/// What the operator must give, computed from all rows at once.
#[derive(Clone)]
struct Model {
    order_by: Vec<SortKey>,
    function: RankLike,
    limit: i64,
    timed: bool,
    live: Bag,
    /// The rows of the partitions that closed.
    closed: Bag,
    late: u64,
}

impl Model {
    fn sort_key(&self, row: &Row) -> Vec<i64> {
        self.order_by
            .iter()
            .map(|key| {
                let value = match key.column {
                    2 if PALETTE[row.2].0.is_none() => {
                        return if key.nulls_first { i64::MIN } else { i64::MAX };
                    }
                    2 => PALETTE[row.2].1,
                    _ => i64::from(row.3),
                };
                if key.descending { -value } else { value }
            })
            .collect()
    }

    fn partitions(&self, rows: &Bag) -> BTreeMap<(Option<i32>, Option<i64>), Vec<Row>> {
        let mut partitions = BTreeMap::<_, Vec<Row>>::new();
        for (row, copies) in rows {
            let partition = (row.0, row.1.filter(|_| self.timed));
            let copies = usize::try_from(*copies).expect("no row is taken back too often");
            let rows = partitions.entry(partition).or_default();
            rows.extend(std::iter::repeat_n(*row, copies));
        }
        for rows in partitions.values_mut() {
            rows.sort_by_key(|row| self.sort_key(row));
        }
        partitions
    }

    /// The first rows of a sorted partition; under `row_number` ties may be any of the equal rows.
    fn first(&self, rows: &[Row]) -> Vec<Row> {
        let limit = usize::try_from(self.limit).expect("a small limit");
        let keys: Vec<Vec<i64>> = rows.iter().map(|row| self.sort_key(row)).collect();
        let kept = (0..rows.len())
            .filter(|&at| match self.function {
                RankLike::RowNumber => at < limit,
                RankLike::Rank => keys.iter().filter(|key| **key < keys[at]).count() < limit,
                RankLike::DenseRank => {
                    let less: BTreeSet<_> = keys.iter().filter(|key| **key < keys[at]).collect();
                    less.len() < limit
                }
            })
            .count();
        rows[..kept].to_vec()
    }

    fn size(&self, rows: &Bag) -> i64 {
        let kept = self.partitions(rows);
        let kept: usize = kept.values().map(|rows| self.first(rows).len()).sum();
        i64::try_from(kept).expect("a few rows")
    }

    /// `got` is the top n of `rows`.
    fn check(&self, rows: &Bag, got: &Bag, what: &str) -> Result<(), TestCaseError> {
        prop_assert!(
            got.iter()
                .all(|(row, copies)| *copies > 0 && rows.get(row).unwrap_or(&0) >= copies),
            "{what}: rows that are not in the input: {got:?} of {rows:?}"
        );
        let all = self.partitions(rows);
        let mut got = self.partitions(got);
        for (partition, rows) in all {
            let got = got.remove(&partition).unwrap_or_default();
            let want = self.first(&rows);
            let keys = |rows: &[Row]| rows.iter().map(|r| self.sort_key(r)).collect::<Vec<_>>();
            prop_assert_eq!(keys(&got), keys(&want), "{} of {:?}", what, partition);
            if self.function != RankLike::RowNumber {
                // Whole tie groups: the same rows, not only the same keys.
                let sorted = |mut rows: Vec<Row>| {
                    rows.sort_unstable();
                    rows
                };
                prop_assert_eq!(sorted(got), sorted(want), "{} of {:?}", what, partition);
            }
        }
        prop_assert!(got.is_empty(), "{what}: more partitions: {got:?}");
        Ok(())
    }
}

/// A row to insert `copies` times, or with `take` one live row (by its place) to take back.
#[derive(Debug, Clone)]
struct Change {
    row: Row,
    copies: i64,
    take: Option<usize>,
}

#[derive(Debug, Clone)]
struct Epoch {
    batches: Vec<Vec<Change>>,
    advance: i64,
    checkpoint: bool,
    /// After a checkpoint: go on from it with this many times the tasks, so that one snapshot covers each new task.
    restart: Option<u32>,
    /// Lose the tasks once before the barrier, when the epoch follows a checkpoint.
    crash: bool,
}

#[derive(Debug, Clone)]
struct Case {
    function: RankLike,
    limit: u64,
    order_by: Vec<SortKey>,
    timed: bool,
    retracts: bool,
    output: TopNOutput,
    tasks: u32,
    epochs: Vec<Epoch>,
}

fn cases(output: TopNOutput) -> impl Strategy<Value = Case> {
    let row = (
        proptest::option::of(0..2_i32),
        proptest::option::weighted(0.8, 0..6_i64),
        0..PALETTE.len(),
        0..3_i32,
    );
    let change = (row, 1..4_i64, proptest::option::weighted(0.4, 0..100_usize))
        .prop_map(|(row, copies, take)| Change { row, copies, take });
    let epoch = (
        proptest::collection::vec(proptest::collection::vec(change, 0..12), 0..3),
        0..3_i64,
        any::<bool>(),
        proptest::option::weighted(0.4, 1..3_u32),
        proptest::bool::weighted(0.3),
    )
        .prop_map(|(batches, advance, checkpoint, restart, crash)| Epoch {
            batches,
            advance,
            checkpoint,
            restart,
            crash,
        });
    let function = prop_oneof![
        Just(RankLike::RowNumber),
        Just(RankLike::Rank),
        Just(RankLike::DenseRank)
    ];
    let output = Just(output);
    let order = any::<[bool; 4]>().prop_map(|[desc, first, by_v, v_desc]| {
        let mut order = vec![SortKey {
            descending: desc,
            nulls_first: first,
            ..by_order()
        }];
        if by_v {
            order.push(SortKey {
                column: 3,
                descending: v_desc,
                nulls_first: true,
            });
        }
        order
    });
    (
        function,
        1..5_u64,
        order,
        any::<bool>(),
        any::<bool>(),
        output,
        1..3_u32,
        proptest::collection::vec(epoch, 1..8),
    )
        .prop_map(
            |(function, limit, order_by, timed, retracts, output, tasks, epochs)| Case {
                function,
                limit,
                order_by,
                timed: timed || output == TopNOutput::Append,
                retracts,
                output,
                tasks,
                epochs,
            },
        )
}

async fn check_case(case: Case) -> Result<(), TestCaseError> {
    let backend = Arc::new(MemoryBackend::default());
    let spec = StreamTopNSpec {
        order_by: case.order_by.clone(),
        retracts: case.retracts,
        output: case.output,
        ..spec(&backend, case.function, case.limit, case.timed)
    };
    let evicts = case.timed && case.output != TopNOutput::Complete;
    let mut model = Model {
        order_by: case.order_by,
        function: case.function,
        limit: i64::try_from(case.limit).expect("a small limit"),
        timed: case.timed,
        live: Bag::new(),
        closed: Bag::new(),
        late: 0,
    };
    let mut run = Run::with(spec.clone(), None, case.tasks, 0).await;
    let mut tasks = case.tasks;
    let mut after_checkpoint = true;
    let mut saved = Vec::new();
    let mut changelog = Bag::new();
    let (mut late, mut evict) = (-1, -1);
    for epoch in case.epochs {
        evict += epoch.advance;
        // What the epoch brings, with the rows it takes back chosen from those there are.
        let mut batches = Vec::new();
        for changes in &epoch.batches {
            let mut rows = Vec::new();
            for change_ in changes {
                let (row, weight) = match change_.take {
                    Some(at) if case.retracts && !model.live.is_empty() => {
                        let at = at % model.live.len();
                        (*model.live.keys().nth(at).expect("a live row"), -1)
                    }
                    _ => (change_.row, change_.copies),
                };
                rows.push((row, weight));
                if evicts && row.1.is_some_and(|time| time <= late) {
                    model.late += 1;
                } else {
                    change(&mut model.live, row, weight);
                }
            }
            batches.push(rows);
        }
        if epoch.crash && after_checkpoint {
            let done = run.epoch;
            run.begin(late, evict).await;
            for rows in &batches {
                run.push(rows).await;
            }
            // The late rows of this epoch are counted again below, by the new tasks.
            let again = batches.iter().flatten();
            let again = again.filter(|(row, _)| evicts && row.1.is_some_and(|t| t <= late));
            model.late = again.count() as u64;
            let restore = RestoreFrom::for_tests(&saved);
            run = Run::with(
                StreamTopNSpec {
                    restore,
                    ..spec.clone()
                },
                None,
                tasks,
                done,
            )
            .await;
        }
        run.begin(late, evict).await;
        for rows in &batches {
            run.push(rows).await;
        }
        prop_assert_eq!(run.late(), model.late);
        let kind = if epoch.checkpoint {
            BarrierKind::Checkpoint
        } else {
            BarrierKind::EpochOnly
        };
        let out = run.barrier(kind).await;

        let mut closing = Bag::new();
        if evicts {
            closing = model.live.clone();
            closing.retain(|row, _| row.1.is_some_and(|time| time <= evict));
            model.live.retain(|row, _| !closing.contains_key(row));
            model.closed.extend(closing.clone());
        }
        match case.output {
            TopNOutput::Changelog => {
                for (row, weight) in out {
                    change(&mut changelog, row, weight);
                }
                let mut all = model.closed.clone();
                all.extend(model.live.clone());
                model.check(&all, &changelog, "the changes so far")?;
            }
            TopNOutput::Complete => model.check(&model.live, &out, "the whole result")?,
            TopNOutput::Append => model.check(&closing, &out, "the closed partitions")?,
        }
        after_checkpoint = epoch.checkpoint;
        if epoch.checkpoint {
            let held = if case.retracts {
                model.live.values().sum()
            } else {
                model.size(&model.live)
            };
            prop_assert_eq!(run.copies().await, held, "the rows in the state");
            saved.clone_from(&run.saved);
            if let Some(times) = epoch.restart {
                tasks = (tasks * times).min(8);
                let restore = RestoreFrom::for_tests(&saved);
                let spec = StreamTopNSpec {
                    restore,
                    ..spec.clone()
                };
                run = Run::with(spec, None, tasks, run.epoch).await;
                model.late = 0;
            }
        }
        late = evict;
    }
    Ok(())
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread().build();
    runtime.expect("a runtime").block_on(future)
}

// One test per output, because they are slow and run side by side: 258 cases in all.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(86))]

    #[test]
    fn any_changelog_run_gives_the_top_rows_of_all_its_input(case in cases(TopNOutput::Changelog)) {
        block_on(check_case(case))?;
    }

    #[test]
    fn any_complete_run_gives_the_top_rows_of_all_its_input(case in cases(TopNOutput::Complete)) {
        block_on(check_case(case))?;
    }

    #[test]
    fn any_append_run_gives_the_top_rows_of_all_its_input(case in cases(TopNOutput::Append)) {
        block_on(check_case(case))?;
    }
}

fn bag(rows: &[(Row, i64)]) -> Bag {
    rows.iter().copied().collect()
}

#[tokio::test]
async fn ties_do_not_depend_on_the_arrival_order() {
    let rows: Vec<Row> = (0..6).map(|v| (Some(1), None, ZERO, v)).collect();
    let mut results = Vec::new();
    for backwards in [false, true] {
        let mut run = Run::new(spec(&Arc::default(), RankLike::RowNumber, 2, false)).await;
        let mut rows = rows.clone();
        if backwards {
            rows.reverse();
        }
        run.begin(-1, -1).await;
        for row in &rows {
            run.insert(&[*row]).await;
        }
        results.push(run.checkpoint().await);
    }
    assert_eq!(results[0], results[1]);
    assert_eq!(results[0].values().sum::<i64>(), 2);
}

#[tokio::test]
async fn a_better_row_replaces_the_last_one_and_a_retraction_brings_it_back() {
    let (one, two): (Row, Row) = ((Some(1), None, ZERO, 1), (Some(1), None, TWO, 2));
    let spec = StreamTopNSpec {
        retracts: true,
        ..spec(&Arc::default(), RankLike::RowNumber, 1, false)
    };
    let mut run = Run::new(spec).await;
    run.begin(-1, -1).await;
    run.insert(&[two]).await;
    assert_eq!(run.barrier(BarrierKind::EpochOnly).await, bag(&[(two, 1)]));
    run.begin(-1, -1).await;
    run.insert(&[one]).await;
    assert_eq!(run.checkpoint().await, bag(&[(two, -1), (one, 1)]));
    run.begin(-1, -1).await;
    run.push(&[(one, -1)]).await;
    assert_eq!(run.checkpoint().await, bag(&[(one, -1), (two, 1)]));
    // An epoch that changes nothing says nothing.
    run.begin(-1, -1).await;
    assert_eq!(run.checkpoint().await, Bag::new());
}

#[tokio::test]
async fn an_insert_only_state_holds_the_top_rows_and_nothing_else() {
    // A million rows of 1,000 partitions.
    let mut run = Run::new(spec(&Arc::default(), RankLike::RowNumber, 10, true)).await;
    let mut value = 0;
    for _ in 0..5 {
        run.begin(-1, -1).await;
        for _ in 0..4 {
            let rows: Vec<Row> = (0..50_000)
                .zip((0..PALETTE.len()).cycle())
                .map(|(at, order)| {
                    value += 1;
                    (Some(at % 1_000), Some(7), order, value)
                })
                .collect();
            run.insert(&rows).await;
        }
        run.checkpoint().await;
        assert_eq!(run.copies().await, 10_000);
    }
    // The watermark closes every partition.
    run.begin(-1, 7).await;
    run.checkpoint().await;
    assert_eq!(run.copies().await, 0);
}

#[tokio::test]
async fn a_full_pool_leaves_the_state_as_it_was() {
    let spec = spec(&Arc::default(), RankLike::Rank, 2, true);
    let mut run = Run::with(spec, Some(64), 1, 0).await;
    run.begin(5, 5).await;
    let rows = batch(&[
        ((Some(1), Some(9), ZERO, 1), 1),
        ((Some(1), Some(2), ZERO, 1), 1),
    ]);
    let Run { op, tasks, .. } = &mut run;
    let local = &mut tasks[0].1;
    op.prefetch(0, &rows, 1 << 20, local).await.expect("a read");
    for _ in 0..2 {
        let out = op.process(0, &rows, local).expect("an answer");
        assert!(matches!(out, OperatorOutput::NeedMemory { bytes } if bytes > 0));
        let task = task_of(local).expect("the task");
        assert!(task.overlay.is_empty() && task.touched.is_empty());
        assert_eq!(task.counters.late, 0);
    }
}

#[tokio::test]
async fn a_row_taken_back_too_often_fails_at_the_barrier() {
    // Without an event time the state is a view's, and a full refresh repairs it.
    for (timed, class) in [
        (false, ErrorClass::KrishivIvmLateRetraction),
        (true, ErrorClass::InternalError),
    ] {
        let row = (Some(1), timed.then_some(10), ZERO, 1);
        let spec = StreamTopNSpec {
            retracts: true,
            ..spec(&Arc::default(), RankLike::Rank, 2, timed)
        };
        let mut run = Run::new(spec).await;
        run.begin(-1, -1).await;
        // Within the epoch the order of an insert and its retraction does not matter.
        run.push(&[(row, -1)]).await;
        run.push(&[(row, 1)]).await;
        assert_eq!(run.checkpoint().await, Bag::new());
        run.begin(-1, -1).await;
        run.push(&[(row, -1)]).await;
        let error = run.try_barrier(BarrierKind::Checkpoint).await;
        let error = error.expect_err("a negative count");
        assert_eq!(error.error_class(), class, "{error}");
    }
}

#[tokio::test]
async fn an_insert_only_input_refuses_a_retraction() {
    let mut run = Run::new(spec(&Arc::default(), RankLike::Rank, 2, false)).await;
    run.begin(-1, -1).await;
    let error = run.try_push(&[((Some(1), None, ZERO, 1), -1)]).await;
    let error = error.expect_err("a retraction").to_string();
    assert!(error.contains("got a retraction"), "{error}");
}

#[tokio::test]
async fn a_row_of_another_task_is_refused() {
    let mut run = Run::with(spec(&Arc::default(), RankLike::Rank, 2, false), None, 8, 0).await;
    run.begin(-1, -1).await;
    let rows: Vec<_> = (0..64).map(|p| ((Some(p), None, ZERO, 1), 1)).collect();
    let rows = batch(&rows);
    // The first of 8 tasks does not own all 64 partitions.
    let Run { op, tasks, .. } = &mut run;
    let error = op.prefetch(0, &rows, 1 << 20, &mut tasks[0].1).await;
    let error = error.expect_err("another task's row").to_string();
    assert!(error.contains("reached the wrong task"), "{error}");
}

#[tokio::test]
async fn calls_out_of_order_are_refused() {
    let mut run = Run::new(spec(&Arc::default(), RankLike::Rank, 2, false)).await;
    let row = ((Some(1), None, ZERO, 1), 1);
    assert!(run.try_push(&[row]).await.is_err(), "no epoch yet");
    run.begin(-1, -1).await;
    run.push(&[row]).await;
    run.epoch += 1;
    let other = run.try_barrier(BarrierKind::EpochOnly).await;
    assert!(other.is_err(), "the barrier of another epoch");
    run.epoch -= 1;
    let rows = batch(&[row]);
    let Run { op, tasks, .. } = &mut run;
    op.prefetch(0, &rows, 1 << 20, &mut tasks[0].1)
        .await
        .expect("a read");
    let inside = run.try_barrier(BarrierKind::EpochOnly).await;
    assert!(inside.is_err(), "a barrier inside a batch");
}

#[tokio::test]
async fn a_batch_with_other_columns_is_refused() {
    let mut run = Run::new(spec(&Arc::default(), RankLike::Rank, 2, false)).await;
    run.begin(-1, -1).await;
    let rows = batch(&[((Some(1), None, ZERO, 1), 1)]);
    let narrow = rows.data().project(&[0, 1, 2]).expect("three columns");
    let Run { op, tasks, .. } = &mut run;
    let narrow = Batch::new(narrow);
    let read = op.prefetch(0, &narrow, 1 << 20, &mut tasks[0].1);
    assert!(read.await.is_err());
    assert_eq!(run.first().counters.late, 0);
}

#[test]
fn a_spec_that_cannot_run_is_refused() {
    let good = |timed| spec(&Arc::default(), RankLike::Rank, 2, timed);
    let time = |ordinal| {
        Some(DedupTime {
            ordinal,
            window: false,
        })
    };
    let refused = [
        StreamTopNSpec {
            limit: 0,
            ..good(true)
        },
        StreamTopNSpec {
            output: TopNOutput::Append,
            ..good(false)
        },
        StreamTopNSpec {
            time: time(1),
            ..good(false)
        },
        StreamTopNSpec {
            partition_by: vec![part(4, DataType::Integer)],
            ..good(false)
        },
        StreamTopNSpec {
            order_by: vec![SortKey {
                column: 4,
                ..by_order()
            }],
            ..good(false)
        },
    ];
    for spec in refused {
        let text = format!("{spec:?}");
        assert!(StreamTopN::new(spec).is_err(), "{text}");
    }
    StreamTopN::new(good(true)).expect("a good spec");
}

/// A damaged row fails the epoch that reads it: a view's with the view's own error, which makes an automatic refresh
/// recompute it, and a stream's with Spark's.
#[tokio::test]
async fn damaged_state_is_refused() {
    use krishiv_common::error::ErrorClass;
    for (timed, class) in [
        (false, ErrorClass::KrishivIvmStateCorrupt),
        (true, ErrorClass::CannotLoadStateStoreUncategorized),
    ] {
        crate::ivm_state::damage::refuses_damage(1, class, async |backend| {
            let mut run = Run::new(StreamTopNSpec {
                backend,
                retracts: !timed,
                ..spec(&Arc::default(), RankLike::RowNumber, 2, timed)
            })
            .await;
            for value in [1, 2] {
                run.begin(-1, -1).await;
                let row = (Some(1), Some(0), ZERO, value);
                run.try_push(&[(row, 1)]).await?;
                run.try_barrier(BarrierKind::Checkpoint).await?;
            }
            Ok(())
        })
        .await;
    }
}
