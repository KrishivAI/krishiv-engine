// SPDX-License-Identifier: Apache-2.0
//! Batch == stream for the top N of each partition of a stream (P4-T034): random schedules run through `StreamTopN`
//! over barriers, checkpoints, crashes and one or three tasks. Rows tie, repeat, are NULL or NaN and, when the event
//! time is a partition column, may be taken back. What the stream returned adds up to the rows a batch query with the
//! same rank function returns over the rows that count.
//!
//! Which rows count: all but the late ones for the changes and for the partitions that close, every row for the whole
//! result (no partition of it closes). `rank` and `dense_rank` return the same rows as the batch query. `row_number`
//! may choose others among rows that tie, so its rows are compared by partition and order value.
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Float64Array, Int64Array, StructArray, TimestampMicrosecondArray};
use arrow_schema::{Field, SchemaRef};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind, stream_targets};
use krishiv_exec::physical::{
    HashScheme, OperatorId, PhysNode, RangeNode, StreamDedupKey, StreamDedupTime, StreamTopNOutput,
    StreamTopNPlan,
};
use krishiv_exec::testing::standalone_task_context;
use krishiv_exec::window::RankLike;
use krishiv_exec::{LocalState, OperatorOutput, SortKey};
use krishiv_kernels::hash::routing::key_group_range;
use krishiv_plan::AttrId;
use krishiv_state::{MemoryBackend, StateSnapshot};
use krishiv_stream::state_layout::{OperatorLayout, RestoreFrom};
use krishiv_stream::topn::StreamTopN;
use krishiv_stream::topn::lower::{topn_spec, topn_state_name};
use krishiv_stream::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp as _, StreamTaskContext};
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochContext, EpochId, QueryId, TaskId, WatermarkView};

mod stream_oracle;
use stream_oracle::{NO_WATERMARK, Rng, S, START, batch_of, run_batch, timestamp};

const SEEDS: u64 = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum By {
    /// No `PARTITION BY`.
    Nothing,
    /// `PARTITION BY k`: a partition never closes.
    Key,
    /// `PARTITION BY k, t`.
    KeyTime,
    /// `PARTITION BY k, window`, of ten seconds.
    KeyWindow,
}

impl By {
    fn has_time(self) -> bool {
        matches!(self, Self::KeyTime | Self::KeyWindow)
    }
}

/// The values of the ORDER BY column and their SQL. The two zeros are one value.
const ORDER: [(Option<f64>, &str); 6] = [
    (None, "CAST(NULL AS DOUBLE)"),
    (Some(-1.5), "-1.5D"),
    (Some(0.0), "0.0D"),
    (Some(2.0), "2.0D"),
    (Some(f64::INFINITY), "CAST('Infinity' AS DOUBLE)"),
    (Some(f64::NAN), "CAST('NaN' AS DOUBLE)"),
];
const ZERO: usize = 2;

#[derive(Debug, Clone, Copy)]
struct Row {
    key: Option<i64>,
    /// Microseconds; the end of the window for [`By::KeyWindow`].
    time: Option<i64>,
    /// An index into [`ORDER`].
    order: usize,
    /// Ids are given in arrival order; a copy of a row has its id too.
    id: i64,
    /// -1 takes a row back.
    weight: i64,
}

impl Row {
    fn order(&self) -> Option<f64> {
        let value = ORDER[self.order].0;
        // Half of the zeros are negative.
        value.map(|v| {
            if self.order == ZERO && self.id % 2 == 0 {
                -v
            } else {
                v
            }
        })
    }
}

struct Epoch {
    late: i64,
    evict: i64,
    kind: BarrierKind,
    batches: Vec<Vec<Row>>,
}

impl Epoch {
    fn is_late(&self, row: &Row) -> bool {
        row.time.is_some_and(|time| time <= self.late)
    }

    fn rows(&self) -> impl Iterator<Item = &Row> {
        self.batches.iter().flatten()
    }
}

struct Schedule {
    by: By,
    output: StreamTopNOutput,
    function: RankLike,
    limit: u64,
    descending: bool,
    nulls_first: bool,
    retracts: bool,
    tasks: u32,
    epochs: Vec<Epoch>,
}

impl Schedule {
    fn new(by: By, output: StreamTopNOutput, function: RankLike, rng: &mut Rng) -> Self {
        let tasks = rng.pick(&[1, 3]);
        let retracts = by.has_time() && rng.chance(60);
        let mut epochs = Vec::new();
        let (mut late, mut evict, mut id) = (NO_WATERMARK, NO_WATERMARK, 0);
        // The rows that can still be taken back.
        let mut live: Vec<Row> = Vec::new();
        for _ in 0..8 {
            let mut batches = Vec::new();
            for _ in 0..rng.below(4) {
                let mut rows: Vec<Row> = Vec::new();
                for _ in 0..1 + rng.below(30) {
                    if retracts && !live.is_empty() && rng.chance(25) {
                        let at = rng.below(i64::try_from(live.len()).unwrap());
                        let row = live.swap_remove(usize::try_from(at).unwrap());
                        rows.push(Row { weight: -1, ..row });
                        continue;
                    }
                    let copied = rows.last().filter(|row| row.weight > 0).copied();
                    let row = copied.filter(|_| rng.chance(10)).unwrap_or_else(|| {
                        id += 1;
                        Row {
                            key: key(rng),
                            time: time(by, late, rng),
                            order: usize::try_from(rng.below(6)).unwrap(),
                            id,
                            weight: 1,
                        }
                    });
                    live.push(row);
                    rows.push(row);
                }
                batches.push(rows);
            }
            evict = evict.max(START) + rng.below(49) * S / 4;
            let kind = if rng.chance(40) {
                BarrierKind::Checkpoint
            } else {
                BarrierKind::EpochOnly
            };
            epochs.push(Epoch {
                late,
                evict,
                kind,
                batches,
            });
            late = evict;
        }
        epochs.push(Epoch {
            late,
            evict: START + 1_000_000 * S,
            kind: BarrierKind::Checkpoint,
            batches: Vec::new(),
        });
        Self {
            by,
            output,
            function,
            limit: u64::try_from(1 + rng.below(4)).unwrap(),
            descending: rng.chance(50),
            nulls_first: rng.chance(50),
            retracts,
            tasks,
            epochs,
        }
    }

    fn plan(&self) -> StreamTopNPlan {
        let key = |column, field, data_type| StreamDedupKey {
            column,
            field,
            data_type,
        };
        let mut partition_by = Vec::new();
        if self.by != By::Nothing {
            partition_by.push(key(0, None, DataType::Long));
        }
        match self.by {
            By::Nothing | By::Key => {}
            By::KeyTime => partition_by.push(key(1, None, DataType::Timestamp)),
            By::KeyWindow => {
                partition_by.extend([0, 1].map(|field| key(1, Some(field), DataType::Timestamp)));
            }
        }
        StreamTopNPlan {
            operator_id: OperatorId(0),
            input: Box::new(PhysNode::Range(RangeNode {
                start: 0,
                end: 1,
                step: 1,
                num_slices: None,
                output: AttrId(0),
            })),
            partition_by,
            order_by: vec![SortKey {
                column: 2,
                descending: self.descending,
                nulls_first: self.nulls_first,
            }],
            function: self.function,
            limit: self.limit,
            retracts: self.retracts,
            time: self.by.has_time().then_some(StreamDedupTime {
                column: 1,
                window: self.by == By::KeyWindow,
            }),
            output: self.output,
        }
    }

    fn arrived(&self) -> impl Iterator<Item = (&Epoch, &Row)> {
        let rows = |epoch| Epoch::rows(epoch).map(move |row| (epoch, row));
        self.epochs.iter().flat_map(rows)
    }

    /// Without partitions that close, no row is late.
    fn is_late(&self, epoch: &Epoch, row: &Row) -> bool {
        self.output != StreamTopNOutput::Complete && self.by.has_time() && epoch.is_late(row)
    }

    /// The rows that count, by id, with their number of copies.
    fn net(&self) -> BTreeMap<i64, (Row, i64)> {
        let mut net: BTreeMap<i64, (Row, i64)> = BTreeMap::new();
        for (epoch, row) in self.arrived() {
            // A partition without an event time never closes.
            let never = self.output == StreamTopNOutput::Append && row.time.is_none();
            if !never && !self.is_late(epoch, row) {
                net.entry(row.id).or_insert((*row, 0)).1 += row.weight;
            }
        }
        net.retain(|_, (_, copies)| *copies != 0);
        net
    }

    /// The top rows by a batch query: ids with their number of copies.
    async fn expected(&self) -> BTreeMap<i64, i64> {
        // A query without rows still has its columns.
        let mut values = "(0L, 0L, 0.0D, 0L)".to_owned();
        for (row, copies) in self.net().into_values() {
            let [k, t] = [row.key, row.time]
                .map(|v| v.map_or_else(|| "CAST(NULL AS BIGINT)".to_owned(), |v| format!("{v}L")));
            for _ in 0..copies {
                write!(values, ", ({k}, {t}, {}, {}L)", ORDER[row.order].1, row.id).unwrap();
            }
        }
        let function = match self.function {
            RankLike::RowNumber => "row_number",
            RankLike::Rank => "rank",
            RankLike::DenseRank => "dense_rank",
        };
        let by = match self.by {
            By::Nothing => "",
            By::Key => "PARTITION BY k",
            By::KeyTime | By::KeyWindow => "PARTITION BY k, t",
        };
        let direction = if self.descending { "DESC" } else { "ASC" };
        let nulls = if self.nulls_first { "FIRST" } else { "LAST" };
        let rows = run_batch(&format!(
            "SELECT id, 1L FROM (SELECT id, {function}() OVER ({by} ORDER BY o {direction} NULLS {nulls}) AS r \
             FROM VALUES {values} AS v(k, t, o, id) WHERE id > 0) WHERE r <= {}",
            self.limit
        ))
        .await;
        sum(rows)
    }

    /// The rows in the form they are compared in, with their number of copies: the partition, the order value and,
    /// where the function does not choose among ties, the id.
    fn comparable(&self, rows: &BTreeMap<i64, i64>) -> BTreeMap<Comparable, i64> {
        let by_id: BTreeMap<i64, Row> = self.arrived().map(|(_, row)| (row.id, *row)).collect();
        let mut out = BTreeMap::new();
        for (id, copies) in rows {
            let row = by_id[id];
            let partition = match self.by {
                By::Nothing => (None, None),
                By::Key => (row.key, None),
                By::KeyTime | By::KeyWindow => (row.key, row.time),
            };
            let id = (self.function != RankLike::RowNumber).then_some(*id);
            *out.entry((partition, row.order, id)).or_insert(0) += copies;
        }
        out
    }
}

type Comparable = ((Option<i64>, Option<i64>), usize, Option<i64>);

/// The weights added up by id, without the ids that add up to nothing.
fn sum(rows: impl IntoIterator<Item = (i64, i64)>) -> BTreeMap<i64, i64> {
    let mut sums = BTreeMap::new();
    for (id, weight) in rows {
        *sums.entry(id).or_insert(0) += weight;
    }
    sums.retain(|_, weight| *weight != 0);
    sums
}

/// Few keys, one of them common, and some NULLs.
fn key(rng: &mut Rng) -> Option<i64> {
    match rng.below(20) {
        0 | 1 => None,
        2..=8 => Some(0),
        n => Some(n % 4),
    }
}

/// A time at most 20 seconds after the late watermark and now and then late; few of them, so that partitions fill.
fn time(by: By, late: i64, rng: &mut Rng) -> Option<i64> {
    let after = late.max(START);
    if by != By::KeyWindow && rng.chance(8) {
        // `window(t)` filters out NULL times.
        return None;
    }
    let step = if by == By::KeyWindow { 10 * S } else { 5 * S };
    let steps = rng.below(20 * S / step + 1) - i64::from(rng.chance(15)) * 3;
    Some((after.div_euclid(step) + steps) * step)
}

/// The columns `k`, `t`, `o` and `id` with the rows' weights.
fn batch(schedule: &Schedule, rows: &[Row]) -> Batch {
    let key: ArrayRef = Arc::new(rows.iter().map(|r| r.key).collect::<Int64Array>());
    let time = if schedule.by == By::KeyWindow {
        let field = |name: &str| Field::new(name, timestamp(), true);
        let fields = vec![field("start"), field("end")].into();
        let parts = vec![times(rows, -10 * S), times(rows, 0)];
        Arc::new(StructArray::new(fields, parts, None))
    } else {
        times(rows, 0)
    };
    let order: ArrayRef = Arc::new(rows.iter().map(Row::order).collect::<Float64Array>());
    let id: ArrayRef = Arc::new(rows.iter().map(|r| Some(r.id)).collect::<Int64Array>());
    let batch = batch_of(vec![key, time, order, id]);
    if !schedule.retracts {
        return batch;
    }
    let weights = Int64Array::from_iter_values(rows.iter().map(|r| r.weight));
    Batch::with_weights(batch.data().clone(), Weights::Column(weights)).unwrap()
}

fn times(rows: &[Row], offset: i64) -> ArrayRef {
    let times = rows.iter().map(|r| r.time.map(|t| t + offset));
    let times = times.collect::<TimestampMicrosecondArray>();
    Arc::new(times.with_timezone("UTC"))
}

/// The rows of each task, as the exchange in front of the operator deals them: by the partition's flat columns.
fn deal(schedule: &Schedule, rows: &[Row]) -> Vec<Vec<Row>> {
    let key: ArrayRef = Arc::new(rows.iter().map(|r| r.key).collect::<Int64Array>());
    let flat = batch_of(vec![key, times(rows, -10 * S), times(rows, 0)]);
    let columns: &[usize] = match schedule.by {
        By::Nothing => &[],
        By::Key => &[0],
        By::KeyTime => &[0, 2],
        By::KeyWindow => &[0, 1, 2],
    };
    let mut targets = Vec::new();
    stream_targets(
        &flat,
        columns,
        HashScheme::KeyGroupV1,
        schedule.tasks,
        &mut targets,
    )
    .unwrap();
    assert_eq!(targets.len(), rows.len());
    let mut dealt = vec![Vec::new(); usize::try_from(schedule.tasks).unwrap()];
    for (row, target) in rows.iter().zip(targets) {
        dealt[usize::try_from(target).unwrap()].push(*row);
    }
    dealt
}

struct Task {
    op: StreamTopN,
    local: LocalState,
    /// Ids and weights.
    returned: Vec<(i64, i64)>,
}

impl Task {
    async fn start(
        schedule: &Schedule,
        partition: u32,
        backend: &Arc<MemoryBackend>,
        restore: Vec<StateSnapshot>,
    ) -> Self {
        let schema: SchemaRef = batch(schedule, &[]).data().schema();
        let backend = Arc::clone(backend);
        let names = [topn_state_name(&schedule.plan(), &schema).unwrap()];
        let names = names.iter().map(String::as_str);
        let layout = OperatorLayout::assign(names, &BTreeMap::new(), &mut 0).unwrap();
        let spec = topn_spec(
            &schedule.plan(),
            schema,
            backend,
            layout,
            RestoreFrom::for_tests(&restore),
        )
        .unwrap();
        let op = StreamTopN::new(spec).unwrap();
        let context = StreamTaskContext {
            query: QueryId(1),
            task: TaskId {
                fragment: 0,
                partition,
            },
            generation: 1,
            writer: krishiv_stream::WriterId([1; 16]),
            conf: Arc::default(),
            key_groups: key_group_range(partition, schedule.tasks),
            released: krishiv_stream::ReleasedThrough::default(),
            first_epoch: krishiv_types::stream::EpochId(0),
            exec: standalone_task_context().unwrap(),
        };
        let local = op.local_state(&context).await.unwrap();
        Self {
            op,
            local,
            returned: Vec::new(),
        }
    }

    fn take(&mut self, batch: &Batch) {
        let ids = batch.data().column(3).as_primitive::<Int64Type>().values();
        match batch.weights() {
            Weights::Const(weight) => self.returned.extend(ids.iter().map(|id| (*id, *weight))),
            Weights::Column(weights) => {
                let rows = ids.iter().copied().zip(weights.values().iter().copied());
                self.returned.extend(rows);
            }
        }
    }

    async fn emit(&mut self, trigger: EmitTrigger) -> Option<Vec<StateSnapshot>> {
        loop {
            match self.op.emit(&trigger, &mut self.local).await.unwrap() {
                EmitStep::Done(snapshots) => return snapshots,
                EmitStep::Batch(batch) => self.take(&batch),
                EmitStep::Continue => {}
                EmitStep::NeedMemory { .. } => panic!("the pool has no limit"),
            }
        }
    }

    async fn push(&mut self, batch: &Batch, budget: usize) {
        loop {
            let step = self.op.prefetch(0, batch, budget, &mut self.local);
            let step = step.await.unwrap();
            match self.op.process(0, batch, &mut self.local).unwrap() {
                OperatorOutput::NeedMoreInput(None) => {}
                other => panic!("the top N returned {other:?} before a barrier"),
            }
            if step == PrefetchStep::Ready {
                return;
            }
        }
    }
}

/// What the stream's committed output adds up to, and how often it was restored from a checkpoint.
async fn run_stream(schedule: &Schedule, rng: &mut Rng) -> (BTreeMap<i64, i64>, usize) {
    let complete = schedule.output == StreamTopNOutput::Complete;
    let mut backend = Arc::new(MemoryBackend::new());
    let mut snapshots: Vec<Vec<StateSnapshot>> = Vec::new();
    let mut committed = Vec::new();
    let (mut restores, mut crashes) = (0, rng.below(4));
    let mut next = 0;
    'start: loop {
        if snapshots.is_empty() {
            backend = Arc::new(MemoryBackend::new());
        } else {
            restores += 1;
        }
        let mut tasks = Vec::new();
        for partition in 0..schedule.tasks {
            let restore = snapshots.get(usize::try_from(partition).unwrap());
            let restore = restore.cloned().unwrap_or_default();
            tasks.push(Task::start(schedule, partition, &backend, restore).await);
        }
        let mut replay = next;
        while let Some(epoch) = schedule.epochs.get(replay) {
            let id = EpochId(u64::try_from(replay).unwrap());
            let start = Arc::new(EpochContext {
                epoch: id,
                batch_timestamp_us: 0,
                watermark: WatermarkView {
                    for_late_events_us: epoch.late,
                    for_eviction_us: epoch.evict,
                },
            });
            for task in &mut tasks {
                task.emit(EmitTrigger::EpochStart(Arc::clone(&start))).await;
            }
            for rows in &epoch.batches {
                if crashes > 0 && rng.chance(12) {
                    crashes -= 1;
                    continue 'start;
                }
                for (task, rows) in tasks.iter_mut().zip(deal(schedule, rows)) {
                    if !rows.is_empty() {
                        let budget = rng.pick(&[1, 300, 5_000, usize::MAX]);
                        task.push(&batch(schedule, &rows), budget).await;
                    }
                }
            }
            let barrier = EmitTrigger::Barrier(BarrierFrame {
                epoch: id,
                kind: epoch.kind,
            });
            let mut taken = Vec::new();
            for task in &mut tasks {
                if complete {
                    // Each result replaces the one before.
                    task.returned.clear();
                }
                taken.extend(task.emit(barrier.clone()).await);
            }
            replay += 1;
            if epoch.kind == BarrierKind::Checkpoint {
                assert_eq!(taken.len(), tasks.len(), "every task has its snapshots");
                snapshots = taken;
                next = replay;
                if complete {
                    committed.clear();
                }
                for task in &mut tasks {
                    committed.append(&mut task.returned);
                }
            }
        }
        return (sum(committed), restores);
    }
}

async fn batch_equals_stream(by: By, output: StreamTopNOutput) {
    let (mut restored, mut late, mut retracted, mut dropped) = (0, 0, 0, 0);
    for seed in 0..SEEDS {
        let mut rng = Rng(seed);
        let functions = [RankLike::RowNumber, RankLike::Rank, RankLike::DenseRank];
        let function = functions[usize::try_from(seed % 3).unwrap()];
        let schedule = Schedule::new(by, output, function, &mut rng);
        let expected = schedule.expected().await;
        let (returned, restores) = run_stream(&schedule, &mut rng).await;
        let [want, got] = [&expected, &returned].map(|rows| schedule.comparable(rows));
        let missing = |of: &BTreeMap<Comparable, i64>, other: &BTreeMap<Comparable, i64>| {
            let rows = of.iter().filter(|(row, n)| other.get(row) != Some(n));
            rows.map(|(row, n)| (*row, *n)).collect::<Vec<_>>()
        };
        assert!(
            want == got,
            "{by:?} {output:?} seed {seed}, {function:?} <= {}, descending {}, nulls first {}, retracts {}, {} tasks: \
             the batch has {:?}, the stream {:?}",
            schedule.limit,
            schedule.descending,
            schedule.nulls_first,
            schedule.retracts,
            schedule.tasks,
            missing(&want, &got),
            missing(&got, &want),
        );
        restored += restores;
        late += schedule
            .arrived()
            .filter(|(e, r)| schedule.is_late(e, r))
            .count();
        retracted += schedule.arrived().filter(|(_, r)| r.weight < 0).count();
        dropped += schedule.net().len() - expected.len();
    }
    assert!(restored > 0, "{by:?} {output:?}: no restore");
    assert!(dropped > 0, "{by:?} {output:?}: every row is a top row");
    if by.has_time() {
        assert!(retracted > 0, "{by:?} {output:?}: no row taken back");
        if output != StreamTopNOutput::Complete {
            assert!(late > 0, "{by:?} {output:?}: no late row");
        }
    }
}

#[tokio::test]
async fn changes_without_a_partition() {
    batch_equals_stream(By::Nothing, StreamTopNOutput::Changelog).await;
}

#[tokio::test]
async fn changes_by_key() {
    batch_equals_stream(By::Key, StreamTopNOutput::Changelog).await;
}

#[tokio::test]
async fn changes_by_key_and_event_time() {
    batch_equals_stream(By::KeyTime, StreamTopNOutput::Changelog).await;
}

#[tokio::test]
async fn changes_by_key_and_window() {
    batch_equals_stream(By::KeyWindow, StreamTopNOutput::Changelog).await;
}

#[tokio::test]
async fn the_whole_result_without_a_partition() {
    batch_equals_stream(By::Nothing, StreamTopNOutput::Complete).await;
}

#[tokio::test]
async fn the_whole_result_by_key() {
    batch_equals_stream(By::Key, StreamTopNOutput::Complete).await;
}

#[tokio::test]
async fn the_whole_result_by_key_and_window() {
    batch_equals_stream(By::KeyWindow, StreamTopNOutput::Complete).await;
}

#[tokio::test]
async fn closed_partitions_by_key_and_event_time() {
    batch_equals_stream(By::KeyTime, StreamTopNOutput::Append).await;
}

#[tokio::test]
async fn closed_partitions_by_key_and_window() {
    batch_equals_stream(By::KeyWindow, StreamTopNOutput::Append).await;
}
