// SPDX-License-Identifier: Apache-2.0
//! The window over batches, barriers, restores and more tasks, against a reference model.

use krishiv_common::error::ErrorClass;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::types::{Float64Type, Int32Type, TimestampMicrosecondType};
use arrow_array::{Float64Array, Int32Array, TimestampMicrosecondArray};
use arrow_schema::TimeUnit;
use krishiv_exec::aggregate::AggregateExpr;
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_exec::window::{FrameBound, FrameUnits, WindowFrame};
use krishiv_kernels::datetime::FixedOffset;
use krishiv_kernels::hash::routing::key_group_range;
use krishiv_memory::{SpillConfig, SpillManager};
use krishiv_state::MemoryBackend;
use krishiv_state::key::slot_start;
use krishiv_state::{StateSlot, StateSnapshot, ValueSchemaId};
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
/// An output row: the input row and the value of each of [`functions`].
type Out = (Row, Vec<Option<i64>>);
/// Output rows and the sum of their weights.
type Outs = BTreeMap<Out, i64>;
/// Rows of the state: the copies of input rows, and the results kept next to them.
type Held = (i64, i64);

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
fn read(out: &Batch, bag: &mut Outs) {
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
        let results = data.columns()[4..].iter().map(|column| {
            column.is_valid(row).then(|| match column.data_type() {
                arrow_schema::DataType::Int32 => {
                    i64::from(column.as_primitive::<Int32Type>().value(row))
                }
                _ => column.as_primitive::<Int64Type>().value(row),
            })
        });
        let weight = match out.weights() {
            Weights::Const(weight) => *weight,
            Weights::Column(weights) => weights.value(row),
        };
        change(bag, (key, results.collect()), weight);
    }
}

fn change<K: Ord>(bag: &mut BTreeMap<K, i64>, row: K, weight: i64) {
    use std::collections::btree_map::Entry;
    match bag.entry(row) {
        Entry::Vacant(place) if weight != 0 => {
            place.insert(weight);
        }
        Entry::Vacant(_) => {}
        Entry::Occupied(place) if *place.get() + weight == 0 => {
            place.remove();
        }
        Entry::Occupied(mut place) => *place.get_mut() += weight,
    }
}

fn part(ordinal: usize, data_type: DataType) -> DedupKeyPart {
    DedupKeyPart {
        ordinal,
        field: None,
        data_type,
    }
}

/// `ORDER BY o, v` with nulls first. Rows that tie differ in their event time or the sign of a zero only.
fn by_order() -> Vec<SortKey> {
    [2, 3]
        .map(|column| SortKey {
            column,
            descending: false,
            nulls_first: true,
        })
        .to_vec()
}

fn function(function: WindowFunction, frame: WindowFrame, name: &str) -> WindowFunctionPlan {
    WindowFunctionPlan {
        function,
        frame,
        filter: None,
        name: name.to_owned(),
    }
}

fn frame(units: FrameUnits, lower: FrameBound, upper: FrameBound) -> WindowFrame {
    WindowFrame {
        units,
        lower,
        upper,
    }
}

fn sum(frame: WindowFrame, name: &str) -> WindowFunctionPlan {
    let sum = AggregateExpr::new(
        AggregateFunction::Sum,
        3,
        arrow_schema::DataType::Int32,
        name,
    );
    function(WindowFunction::Aggregate(sum), frame, name)
}

/// `row_number()`, `rank()`, `sum(v)` up to the row's peers, `sum(v)` of the row and the one before, `lead(v)` and
/// `sum(v)` of the partition: their values depend on the row's place, on its peers and on rows on both sides.
fn functions() -> Vec<WindowFunctionPlan> {
    use FrameBound::{CurrentRow, Offset, UnboundedPreceding};
    let running = frame(FrameUnits::Rows, UnboundedPreceding, CurrentRow);
    let lead = WindowFunction::Offset {
        input: 3,
        offset: 1,
        default: None,
        ignore_nulls: false,
        data_type: arrow_schema::DataType::Int32,
    };
    vec![
        function(WindowFunction::RowNumber, running, "n"),
        function(WindowFunction::Rank, running, "r"),
        sum(
            frame(FrameUnits::Range, UnboundedPreceding, CurrentRow),
            "peers",
        ),
        sum(frame(FrameUnits::Rows, Offset(-1), CurrentRow), "two"),
        function(lead, frame(FrameUnits::Rows, Offset(1), Offset(1)), "next"),
        sum(WindowFrame::whole(FrameUnits::Rows), "all"),
    ]
}

/// The spec of [`functions`] `OVER (PARTITION BY p[, t] ORDER BY o, v)`.
fn spec(backend: &Arc<MemoryBackend>, timed: bool) -> StreamWindowSpec {
    let mut partition_by = vec![part(0, DataType::Integer)];
    if timed {
        partition_by.push(part(1, DataType::Timestamp));
    }
    StreamWindowSpec {
        operator: StateOperatorId(3),
        schema: schema(),
        partition_by,
        order_by: by_order(),
        functions: functions(),
        ansi: false,
        zone: ZoneRef::Fixed(FixedOffset(0)),
        moments: MomentRules::default(),
        spill: None,
        retracts: false,
        time: timed.then_some(DedupTime {
            ordinal: 1,
            window: false,
        }),
        output: WindowOutput::Changelog,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: test_layout(&["window_rows.k1"]),
        restore: None,
    }
}

/// A spill directory that goes with the test.
struct SpillDir {
    manager: Option<SpillManager>,
    dir: PathBuf,
}

impl SpillDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target")
            .join(format!("stream-window-unit-{}-{next}", std::process::id()));
        let manager = SpillManager::open(&SpillConfig {
            dir: dir.clone(),
            ..SpillConfig::default()
        });
        Self {
            manager: Some(manager.expect("a spill manager")),
            dir,
        }
    }

    fn scope(&self) -> SpillScope {
        let manager = self.manager.as_ref().expect("a spill manager");
        manager.scope().expect("a spill scope")
    }
}

impl Drop for SpillDir {
    fn drop(&mut self) {
        drop(self.manager.take());
        let _ = std::fs::remove_dir_all(&self.dir);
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
    op: StreamWindow,
    tasks: Vec<(StreamTaskContext, LocalState)>,
    epoch: u64,
    /// The snapshots of the last checkpoint.
    saved: Vec<StateSnapshot>,
}

impl Run {
    async fn new(spec: StreamWindowSpec) -> Self {
        Self::with(spec, None, 1, 0).await
    }

    /// `tasks` tasks that go on after epoch `epoch`.
    async fn with(spec: StreamWindowSpec, memory: Option<usize>, tasks: u32, epoch: u64) -> Self {
        let op = StreamWindow::new(spec).expect("an operator");
        let mut locals = Vec::new();
        for task in 0..tasks {
            let groups = key_group_range(task, tasks);
            let ctx = context(memory, groups);
            let local = op.local_state(&ctx).await.expect("a task");
            locals.push((ctx, local));
        }
        Self {
            op,
            tasks: locals,
            epoch,
            saved: Vec::new(),
        }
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
        for (ctx, local) in &mut self.tasks {
            let own: Vec<(Row, i64)> = rows
                .iter()
                .zip(&routes)
                .filter(|(_, group)| ctx.key_groups.contains(&u32::from(**group)))
                .map(|(row, _)| *row)
                .collect();
            let own = batch(&own);
            self.op.prefetch(0, &own, 1 << 20, local).await?;
            match self.op.process(0, &own, local)? {
                OperatorOutput::NeedMoreInput(None) => {}
                _ => panic!("a window answers at a barrier only"),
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

    async fn try_barrier(&mut self, kind: BarrierKind) -> Result<Outs> {
        let trigger = EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(self.epoch),
            kind,
        });
        let mut bag = Outs::new();
        if kind == BarrierKind::Checkpoint {
            self.saved.clear();
        }
        for (ctx, local) in &mut self.tasks {
            loop {
                match self.op.emit(&trigger, local).await? {
                    EmitStep::Batch(out) => read(&out, &mut bag),
                    EmitStep::Continue => {}
                    EmitStep::NeedMemory { bytes } => {
                        let freed = self.op.spill(ctx, bytes, local).await?;
                        assert!(freed > 0, "a barrier that cannot get {bytes} bytes");
                    }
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

    async fn barrier(&mut self, kind: BarrierKind) -> Outs {
        self.try_barrier(kind).await.expect("a barrier")
    }

    async fn checkpoint(&mut self) -> Outs {
        self.barrier(BarrierKind::Checkpoint).await
    }

    fn late(&mut self) -> u64 {
        self.tasks
            .iter_mut()
            .map(|(_, local)| task_of(local).expect("the task").counters.late)
            .sum()
    }

    async fn held(&mut self) -> Held {
        let (mut copies, mut results) = (0, 0);
        for (ctx, local) in &mut self.tasks {
            let task = task_of(local).expect("the task");
            for group in ctx.key_groups.clone() {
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
                    for (_, value) in &chunk.entries {
                        match Stored::decode(PLACE, value).expect("an entry") {
                            Stored::Row(entry) => {
                                assert!(entry.copies > 0, "a row that is gone");
                                copies += entry.copies;
                            }
                            Stored::Result(_) => results += 1,
                        }
                    }
                    match chunk.next {
                        Some(next) => at = next,
                        None => break,
                    }
                }
            }
        }
        (copies, results)
    }
}

/// What the operator must give, computed from all rows at once.
struct Model {
    order_by: Vec<SortKey>,
    timed: bool,
    live: Bag,
    /// What the partitions that closed gave.
    closed: Outs,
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

    /// The row without what tells ties apart: which of them gets which value is the operator's to choose.
    fn plain(&self, row: Row) -> Row {
        let order = if row.2 == ZERO - 1 { ZERO } else { row.2 };
        (row.0, row.1.filter(|_| self.timed), order, row.3)
    }

    fn plain_outs(&self, outs: &Outs) -> Outs {
        let mut plain = Outs::new();
        for ((row, results), weight) in outs {
            change(&mut plain, (self.plain(*row), results.clone()), *weight);
        }
        plain
    }

    /// Each of `rows` with its values, as [`Model::plain`] rows.
    fn window(&self, rows: &Bag) -> Outs {
        let mut partitions = BTreeMap::<_, Vec<Row>>::new();
        for (row, copies) in rows {
            let row = self.plain(*row);
            let copies = usize::try_from(*copies).expect("no row is taken back too often");
            let rows = partitions.entry((row.0, row.1)).or_default();
            rows.extend(std::iter::repeat_n(row, copies));
        }
        let mut outs = Outs::new();
        for rows in partitions.values_mut() {
            rows.sort_by_key(|row| self.sort_key(row));
            let keys: Vec<_> = rows.iter().map(|row| self.sort_key(row)).collect();
            let sum = |rows: &[Row]| Some(rows.iter().map(|row| i64::from(row.3)).sum());
            for (at, row) in rows.iter().enumerate() {
                let before = keys.partition_point(|key| *key < keys[at]);
                let peers = keys.partition_point(|key| *key <= keys[at]);
                let results = vec![
                    i64::try_from(at + 1).ok(),
                    i64::try_from(before + 1).ok(),
                    sum(&rows[..peers]),
                    sum(&rows[at.saturating_sub(1)..=at]),
                    rows.get(at + 1).map(|row| i64::from(row.3)),
                    sum(rows),
                ];
                change(&mut outs, (*row, results), 1);
            }
        }
        outs
    }
}

/// The input rows in `outs`.
fn inputs(outs: &Outs) -> Bag {
    let mut rows = Bag::new();
    for ((row, _), weight) in outs {
        change(&mut rows, *row, *weight);
    }
    rows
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
    order_by: Vec<SortKey>,
    timed: bool,
    retracts: bool,
    output: WindowOutput,
    tasks: u32,
    epochs: Vec<Epoch>,
}

fn cases(output: WindowOutput) -> impl Strategy<Value = Case> {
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
    let output = Just(output);
    let order = any::<[bool; 3]>().prop_map(|[desc, nulls_first, v_desc]| {
        let mut order = by_order();
        order[0].descending = desc;
        order[0].nulls_first = nulls_first;
        order[1].descending = v_desc;
        order
    });
    (
        order,
        any::<bool>(),
        any::<bool>(),
        output,
        1..3_u32,
        proptest::collection::vec(epoch, 1..8),
    )
        .prop_map(|(order_by, timed, retracts, output, tasks, epochs)| Case {
            order_by,
            timed: timed || output == WindowOutput::Append,
            retracts,
            output,
            tasks,
            epochs,
        })
}

async fn check_case(case: Case) -> Result<(), TestCaseError> {
    let backend = Arc::new(MemoryBackend::default());
    let spec = StreamWindowSpec {
        order_by: case.order_by.clone(),
        retracts: case.retracts,
        output: case.output,
        ..spec(&backend, case.timed)
    };
    let evicts = case.timed;
    let mut model = Model {
        order_by: case.order_by,
        timed: case.timed,
        live: Bag::new(),
        closed: Outs::new(),
        late: 0,
    };
    let mut run = Run::with(spec.clone(), None, case.tasks, 0).await;
    let mut tasks = case.tasks;
    let mut after_checkpoint = true;
    let mut saved = Vec::new();
    let mut changelog = Outs::new();
    let mut closed = Bag::new();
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
                StreamWindowSpec {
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
            for (out, weight) in model.window(&closing) {
                change(&mut model.closed, out, weight);
            }
            closed.extend(closing.clone());
        }
        match case.output {
            WindowOutput::Changelog => {
                for (row, weight) in out {
                    change(&mut changelog, row, weight);
                }
                prop_assert!(changelog.values().all(|weight| *weight > 0));
                let mut want = model.closed.clone();
                for (out, weight) in model.window(&model.live) {
                    change(&mut want, out, weight);
                }
                prop_assert_eq!(model.plain_outs(&changelog), want, "the changes so far");
                let mut all = closed.clone();
                all.extend(model.live.clone());
                prop_assert_eq!(inputs(&changelog), all, "the rows so far");
            }
            WindowOutput::Append => {
                let want = model.window(&closing);
                prop_assert_eq!(model.plain_outs(&out), want, "the closed partitions");
                prop_assert_eq!(inputs(&out), closing, "the closed rows");
            }
        }
        after_checkpoint = epoch.checkpoint;
        if epoch.checkpoint {
            let copies = model.live.values().sum();
            let results = match case.output {
                WindowOutput::Changelog => copies,
                WindowOutput::Append => 0,
            };
            prop_assert_eq!(run.held().await, (copies, results), "the state");
            saved.clone_from(&run.saved);
            if let Some(times) = epoch.restart {
                tasks = (tasks * times).min(8);
                let restore = RestoreFrom::for_tests(&saved);
                let spec = StreamWindowSpec {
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

// One test per output, because they are slow and run side by side: 172 cases in all.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(86))]

    #[test]
    fn any_changelog_run_gives_the_window_of_all_its_input(case in cases(WindowOutput::Changelog)) {
        block_on(check_case(case))?;
    }

    #[test]
    fn any_append_run_gives_the_window_of_all_its_input(case in cases(WindowOutput::Append)) {
        block_on(check_case(case))?;
    }
}

/// The spec with `sum(v)` of the whole partition alone.
fn total(timed: bool) -> StreamWindowSpec {
    StreamWindowSpec {
        functions: vec![sum(WindowFrame::whole(FrameUnits::Rows), "all")],
        ..spec(&Arc::default(), timed)
    }
}

fn outs(rows: &[(Row, i64, i64)]) -> Outs {
    let outs = rows.iter();
    outs.map(|(row, value, weight)| ((*row, vec![Some(*value)]), *weight))
        .collect()
}

#[tokio::test]
async fn only_rows_whose_values_changed_are_sent() {
    let spec = StreamWindowSpec {
        functions: vec![sum(
            frame(
                FrameUnits::Rows,
                FrameBound::UnboundedPreceding,
                FrameBound::CurrentRow,
            ),
            "running",
        )],
        retracts: true,
        ..spec(&Arc::default(), false)
    };
    let mut run = Run::new(spec).await;
    let [first, second, third] = [1, 2, 3].map(|v| (Some(1), None, ZERO, v));
    run.begin(-1, -1).await;
    run.insert(&[first, third]).await;
    assert_eq!(
        run.barrier(BarrierKind::EpochOnly).await,
        outs(&[(first, 1, 1), (third, 4, 1)])
    );
    // The row before the new one keeps its value.
    run.begin(-1, -1).await;
    run.insert(&[second]).await;
    let out = run.checkpoint().await;
    assert_eq!(out, outs(&[(second, 3, 1), (third, 4, -1), (third, 6, 1)]));
    // Taking it back brings the first result back.
    run.begin(-1, -1).await;
    run.push(&[(second, -1)]).await;
    let out = run.checkpoint().await;
    assert_eq!(out, outs(&[(second, 3, -1), (third, 6, -1), (third, 4, 1)]));
    assert_eq!(run.held().await, (2, 2));
    run.begin(-1, -1).await;
    assert_eq!(run.checkpoint().await, Outs::new());
}

#[tokio::test]
async fn copies_of_a_row_come_and_go_one_by_one() {
    let spec = StreamWindowSpec {
        retracts: true,
        ..total(false)
    };
    let mut run = Run::new(spec).await;
    let row = (Some(1), None, ZERO, 2);
    run.begin(-1, -1).await;
    run.push(&[(row, 3)]).await;
    assert_eq!(run.checkpoint().await, outs(&[(row, 6, 3)]));
    assert_eq!(run.held().await, (3, 3));
    run.begin(-1, -1).await;
    run.push(&[(row, -2)]).await;
    assert_eq!(run.checkpoint().await, outs(&[(row, 6, -3), (row, 2, 1)]));
    assert_eq!(run.held().await, (1, 1));
    run.begin(-1, -1).await;
    run.push(&[(row, -1)]).await;
    assert_eq!(run.checkpoint().await, outs(&[(row, 2, -1)]));
    assert_eq!(run.held().await, (0, 0));
    // Come and gone within an epoch: nobody hears of it.
    run.begin(-1, -1).await;
    run.push(&[(row, 1)]).await;
    run.push(&[(row, -1)]).await;
    assert_eq!(run.checkpoint().await, Outs::new());
    assert_eq!(run.held().await, (0, 0));
}

#[tokio::test]
async fn no_order_and_no_partition_is_one_partition() {
    let spec = StreamWindowSpec {
        partition_by: Vec::new(),
        order_by: Vec::new(),
        ..total(false)
    };
    let mut run = Run::with(spec, None, 2, 0).await;
    let a = (Some(1), None, ZERO, 1);
    let b = (None, Some(4), TWO, 2);
    run.begin(-1, -1).await;
    run.insert(&[a, b]).await;
    assert_eq!(run.checkpoint().await, outs(&[(a, 3, 1), (b, 3, 1)]));
}

#[tokio::test]
async fn equal_floats_are_one_partition() {
    let spec = StreamWindowSpec {
        partition_by: vec![part(2, DataType::Double)],
        ..total(false)
    };
    let mut run = Run::new(spec).await;
    let [minus, zero, nan, null] = [ZERO - 1, ZERO, 6, 0].map(|order| (Some(1), None, order, 1));
    run.begin(-1, -1).await;
    run.insert(&[minus, zero, nan, nan, null]).await;
    assert_eq!(
        run.checkpoint().await,
        outs(&[(minus, 2, 1), (zero, 2, 1), (nan, 2, 2), (null, 1, 1)])
    );
}

#[tokio::test]
async fn a_partition_larger_than_memory_is_spilled_when_it_closes() {
    const EPOCHS: i32 = 12;
    const ROWS: i32 = 5_000;
    let dir = SpillDir::new();
    let scope = dir.scope();
    // Counts the files: the operator spills its window itself, so the driver does not see it.
    let files = Arc::new(AtomicU64::new(0));
    scope.set_test_writer_hook(Arc::new({
        let files = Arc::clone(&files);
        move || {
            files.fetch_add(1, Ordering::Relaxed);
        }
    }));
    let spec = StreamWindowSpec {
        output: WindowOutput::Append,
        spill: Some(scope),
        ..spec(&Arc::default(), true)
    };
    let mut run = Run::with(spec, Some(4 << 20), 1, 0).await;
    let mut model = Model {
        order_by: by_order(),
        timed: true,
        live: Bag::new(),
        closed: Outs::new(),
        late: 0,
    };
    for epoch in 0..EPOCHS {
        run.begin(-1, -1).await;
        let rows = (0..ROWS).map(|n| (Some(1), Some(5), TWO, n * EPOCHS + epoch));
        let rows = rows.collect::<Vec<_>>();
        for rows in rows.chunks(500) {
            run.insert(rows).await;
        }
        for row in rows {
            change(&mut model.live, row, 1);
        }
        assert_eq!(run.checkpoint().await, Outs::new());
    }
    assert_eq!(files.load(Ordering::Relaxed), 0);
    run.begin(5, 5).await;
    let out = run.checkpoint().await;
    assert!(files.load(Ordering::Relaxed) > 0, "nothing was spilled");
    assert!(out == model.window(&model.live), "other rows or values");
    assert_eq!(run.held().await, (0, 0));
}

#[tokio::test]
async fn a_full_pool_leaves_the_state_as_it_was() {
    let mut run = Run::with(spec(&Arc::default(), true), Some(64), 1, 0).await;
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
        let spec = StreamWindowSpec {
            retracts: true,
            ..total(timed)
        };
        let mut run = Run::new(spec).await;
        run.begin(-1, -1).await;
        // Within the epoch the order of an insert and its retraction does not matter.
        run.push(&[(row, -1)]).await;
        run.push(&[(row, 1)]).await;
        assert_eq!(run.checkpoint().await, Outs::new());
        run.begin(-1, -1).await;
        run.push(&[(row, -1)]).await;
        let error = run.try_barrier(BarrierKind::Checkpoint).await;
        let error = error.expect_err("a negative count");
        assert_eq!(error.error_class(), class, "{error}");
    }
}

#[tokio::test]
async fn an_insert_only_input_refuses_a_retraction() {
    let mut run = Run::new(total(false)).await;
    run.begin(-1, -1).await;
    let error = run.try_push(&[((Some(1), None, ZERO, 1), -1)]).await;
    let error = error.expect_err("a retraction").to_string();
    assert!(error.contains("got a retraction"), "{error}");
}

#[tokio::test]
async fn a_row_of_another_task_is_refused() {
    let mut run = Run::with(total(false), None, 2, 0).await;
    run.begin(-1, -1).await;
    let rows: Vec<_> = (0..64).map(|p| ((Some(p), None, ZERO, 1), 1)).collect();
    let local = &mut run.tasks[0].1;
    let read = run.op.prefetch(0, &batch(&rows), 1 << 20, local).await;
    let error = read.expect_err("a foreign row").to_string();
    assert!(error.contains("reached the wrong task"), "{error}");
}

#[tokio::test]
async fn calls_out_of_order_are_refused() {
    let mut run = Run::new(total(false)).await;
    let rows = batch(&[((Some(1), None, ZERO, 1), 1)]);
    let process = run.op.process(0, &rows, &mut run.tasks[0].1);
    let error = process.expect_err("no lookup").to_string();
    assert!(error.contains("did not look up"), "{error}");

    run.epoch = 1;
    let error = run.try_barrier(BarrierKind::EpochOnly).await;
    let error = error.expect_err("no epoch").to_string();
    assert!(error.contains("a barrier of epoch 1 reached"), "{error}");

    run.epoch = 0;
    run.begin(-1, -1).await;
    let local = &mut run.tasks[0].1;
    run.op
        .prefetch(0, &rows, 1 << 20, local)
        .await
        .expect("a read");
    let error = run.try_barrier(BarrierKind::EpochOnly).await;
    let error = error.expect_err("an open batch").to_string();
    assert!(error.contains("inside a batch"), "{error}");
}

#[test]
fn a_spec_that_cannot_run_is_refused() {
    let good = || spec(&Arc::default(), true);
    let bad = [
        (
            StreamWindowSpec {
                functions: Vec::new(),
                ..good()
            },
            "needs a function",
        ),
        (
            StreamWindowSpec {
                output: WindowOutput::Append,
                ..spec(&Arc::default(), false)
            },
            "needs a partition column with a watermark",
        ),
        (
            StreamWindowSpec {
                partition_by: vec![part(0, DataType::Integer)],
                ..good()
            },
            "is not a partition column",
        ),
        (
            StreamWindowSpec {
                partition_by: vec![part(9, DataType::Integer)],
                ..spec(&Arc::default(), false)
            },
            "is partitioned by column 9 of 4",
        ),
        (
            StreamWindowSpec {
                order_by: vec![SortKey {
                    column: 7,
                    ..by_order()[0]
                }],
                ..good()
            },
            "is ordered by column 7 of 4",
        ),
    ];
    for (spec, text) in bad {
        let error = StreamWindow::new(spec).expect_err(text).to_string();
        assert!(error.contains(text), "{error}");
    }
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
            let mut run = Run::new(StreamWindowSpec {
                backend,
                ..total(timed)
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
