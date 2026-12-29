// SPDX-License-Identifier: Apache-2.0
//! Batch == stream for the join of two streams (S13, acceptance 2): random schedules of both inputs run through
//! `SymmetricJoin` over barriers, checkpoints, crashes and one or three tasks. Once a last watermark has passed all the
//! data, the rows returned are the rows the same join returns as a batch query over the same rows.
//!
//! Conditions: an interval, a window key and a raw event-time key. A one-sided time condition needs the key-first state
//! layout and is not covered here.
//!
//! A stream differs from the batch query in three ways, all as in Spark 4.2.0 (`tests/spark-golden/streaming/join`):
//! - a full outer join matches NULL `=` NULL keys (`full_outer-nulls`), so its batch query compares `k` with `<=>`;
//! - a preserved row without an event time is held for ever and never returned ([`Schedule::never_returned`]);
//! - a left semi join does not match a right row that expires in the epoch it arrives in with that epoch's left rows
//!   (`left_semi-*`, rule 21 of the README; [`Schedule::expires_on_arrival`]).
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{
    Array as _, ArrayRef, BooleanArray, Int64Array, RecordBatch, StructArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef, TimeUnit};
use futures::StreamExt as _;
use krishiv_common::config::Config;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind, stream_targets};
use krishiv_exec::physical::{
    HashScheme, OperatorId, PhysNode, RangeNode, StreamJoinBound, StreamJoinColumn, StreamJoinEnd,
    StreamJoinKey, StreamJoinPredicates, StreamJoinRange, StreamJoinSide, StreamJoinTime,
    StreamJoinType, StreamSymmetricJoinPlan, WorkerContext,
};
use krishiv_exec::planner::{DefaultPlanner, MemoryTables, PhysicalPlanner as _, PlanningContext};
use krishiv_exec::testing::standalone_task_context;
use krishiv_exec::{
    ExecConfig, Executor, FnPredicate, LocalState, OperatorOutput, Predicate, QueryContext,
    QueryRunner, Scheduler as _, TokioClock, TokioExecutor, WorkloadClass,
};
use krishiv_kernels::hash::routing::key_group_range;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_plan::analyzer::testing::context;
use krishiv_plan::analyzer::{Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf};
use krishiv_plan::{AttrId, SourceId};
use krishiv_state::{MemoryBackend, StateSnapshot};
use krishiv_stream::join::lower::{JoinState, join_spec};
use krishiv_stream::join::symmetric::SymmetricJoin;
use krishiv_stream::{
    EmitStep, EmitTrigger, PrefetchStep, ReleasedThrough, StreamStateOp as _, StreamTaskContext,
    WriterId,
};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, QueryId, TaskId, WatermarkView};

/// One second, in microseconds.
const S: i64 = 1_000_000;
/// The event time the schedules start at.
const START: i64 = 1_700_000_000 * S;
const NO_WATERMARK: i64 = i64::MIN;
/// The id of the side that is NULL.
const NONE: i64 = -1;
const BUCKET_MS: &str = "krishiv.stream.join.stateBucketMs";
const SEEDS: u64 = 24;

/// `SplitMix64`.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// In `0..n`.
    fn below(&mut self, n: i64) -> i64 {
        i64::try_from(self.next() % u64::try_from(n).unwrap()).unwrap()
    }

    /// True `percent` times in a hundred.
    fn chance(&mut self, percent: i64) -> bool {
        self.below(100) < percent
    }

    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[usize::try_from(self.below(i64::try_from(of.len()).unwrap())).unwrap()]
    }
}

/// The time condition, next to `l.k = r.k`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum On {
    /// `r.t >= l.t AND r.t < l.t + INTERVAL 10 SECONDS`.
    Interval,
    /// `l.window = r.window`, of ten seconds.
    Window,
    /// `l.t = r.t`.
    RawTime,
}

#[derive(Debug, Clone, Copy)]
struct Row {
    key: Option<i64>,
    /// Microseconds; the end of the window for [`On::Window`].
    time: Option<i64>,
    /// At or below the watermark for late rows, of a side that has no watermark: it is not dropped, and finds nothing.
    old: bool,
    /// Ids are given in arrival order, over both inputs.
    id: i64,
}

struct Epoch {
    late: i64,
    evict: i64,
    kind: BarrierKind,
    /// The input (0 left, 1 right) and its rows.
    batches: Vec<(usize, Vec<Row>)>,
}

struct Schedule {
    on: On,
    join_type: StreamJoinType,
    /// Whether each side has a watermark; one is enough to bound a join on the event time.
    watermarked: [bool; 2],
    /// `l.id % 7 <> 0`.
    left_predicate: bool,
    /// `r.id % 5 <> 0`.
    right_predicate: bool,
    /// `(l.id + r.id) % 3 <> 0`.
    residual: bool,
    tasks: u32,
    epochs: Vec<Epoch>,
}

/// Which sides an outer join preserves.
fn preserved(join_type: StreamJoinType) -> [bool; 2] {
    let full = join_type == StreamJoinType::FullOuter;
    [
        full || join_type == StreamJoinType::LeftOuter,
        full || join_type == StreamJoinType::RightOuter,
    ]
}

impl Schedule {
    fn new(on: On, join_type: StreamJoinType, rng: &mut Rng) -> Self {
        // Spark's full outer join would also match a NULL raw time with a NULL raw time; no golden has it.
        let null_times = [
            true,
            on != On::RawTime || join_type != StreamJoinType::FullOuter,
        ];
        let watermarked = match on {
            On::Interval => [true, true],
            On::Window | On::RawTime => rng.pick(&[[true, true], [true, false], [false, true]]),
        };
        let mut epochs = Vec::new();
        let (mut late, mut evict, mut id) = (NO_WATERMARK, NO_WATERMARK, 1);
        for n in 0..8 {
            if n > 0 {
                evict = evict.max(START) + rng.below(49) * S / 4;
            }
            let mut batches = Vec::new();
            for _ in 0..rng.below(8) {
                let input = usize::from(rng.chance(50));
                let rows = (0..=rng.below(24))
                    .map(|_| {
                        id += 1;
                        let null = null_times[input] && rng.chance(4);
                        let back = !watermarked[input] && rng.chance(30);
                        let after = late.max(START) - if back { 30 * S } else { 0 };
                        let time = (!null).then(|| time(on, after, rng));
                        Row {
                            key: key(rng),
                            time,
                            old: time.is_some_and(|time| time <= late),
                            id,
                        }
                    })
                    .collect();
                batches.push((input, rows));
            }
            epochs.push(Epoch {
                late,
                evict,
                kind: if rng.chance(40) {
                    BarrierKind::Checkpoint
                } else {
                    BarrierKind::EpochOnly
                },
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
            on,
            join_type,
            watermarked,
            left_predicate: rng.chance(50),
            right_predicate: rng.chance(50),
            residual: rng.chance(50),
            tasks: rng.pick(&[1, 3]),
            epochs,
        }
    }

    fn rows(&self, side: usize) -> impl Iterator<Item = Row> + '_ {
        let batches = self.epochs.iter().flat_map(|e| &e.batches);
        batches
            .filter(move |b| b.0 == side)
            .flat_map(|b| b.1.iter().copied())
    }

    /// Whether the watermark for eviction of the epoch a right row arrives in passes the row's state: no later left row
    /// can match it.
    fn expires_on_arrival(&self, epoch: &Epoch, row: Row) -> bool {
        let expired = match self.on {
            // `r.t >= l.t`: Spark's state watermark is one millisecond below that of an end that is included.
            On::Interval => epoch.evict.saturating_sub(1_000),
            On::Window | On::RawTime => epoch.evict,
        };
        row.time.is_some_and(|time| time <= expired)
    }

    /// Whether the stream never returns this row of a preserved side, which the batch query returns with NULLs. A row
    /// that fails its own side's condition is returned as it arrives, unless its window is NULL.
    fn never_returned(&self, side: usize, row: Row) -> bool {
        let fails = match side {
            0 => self.left_predicate && row.id % 7 == 0,
            _ => self.right_predicate && row.id % 5 == 0,
        };
        row.time.is_none() && (self.on == On::Window || !fails)
    }

    fn plan(&self) -> StreamSymmetricJoinPlan {
        let window = self.on == On::Window;
        let [left, right] = [0, 1].map(|side| StreamJoinSide {
            input: Box::new(PhysNode::Range(RangeNode {
                start: 0,
                end: 1,
                step: 1,
                num_slices: None,
                output: AttrId(0),
            })),
            time: Some(StreamJoinTime {
                column: 1,
                window,
                late: self.watermarked[side],
                // `window(t)` filters out NULL times (golden `left_outer-window_key-null-time`).
                keep_null: preserved(self.join_type)[side] && !window,
            }),
            predicate: None,
        });
        let key = |column, field, data_type| {
            let part = StreamJoinColumn { column, field };
            StreamJoinKey {
                left: part,
                right: part,
                data_type,
                null_safe: false,
            }
        };
        let end = |offset_us, strict| Some(StreamJoinEnd { offset_us, strict });
        let mut keys = vec![key(0, None, DataType::Long)];
        let bound = match self.on {
            On::Interval => StreamJoinBound::Time {
                left: StreamJoinRange {
                    lower: end(-10 * S, true),
                    upper: end(0, false),
                },
                right: StreamJoinRange {
                    lower: end(0, false),
                    upper: end(10 * S, true),
                },
            },
            On::Window => {
                keys.push(key(1, Some(0), DataType::Timestamp));
                keys.push(key(1, Some(1), DataType::Timestamp));
                StreamJoinBound::Key(2)
            }
            On::RawTime => {
                keys.push(key(1, None, DataType::Timestamp));
                StreamJoinBound::Key(1)
            }
        };
        StreamSymmetricJoinPlan {
            operator_id: OperatorId(7),
            join_type: self.join_type,
            left,
            right,
            keys,
            bound,
            residual: None,
        }
    }

    fn predicates(&self) -> StreamJoinPredicates {
        let (interval, residual) = (self.on == On::Interval, self.residual);
        let pairs = move |pairs: &RecordBatch| {
            let id = |column| pairs.column(column).as_primitive::<Int64Type>();
            let mut keep: BooleanArray = (0..pairs.num_rows())
                .map(|i| Some(!residual || (id(2).value(i) + id(5).value(i)) % 3 != 0))
                .collect();
            if interval {
                let time = |column: usize| {
                    pairs
                        .column(column)
                        .as_primitive::<TimestampMicrosecondType>()
                };
                keep = (0..pairs.num_rows())
                    .map(|i| {
                        let [l, r] = [time(1), time(4)].map(|t| t.is_valid(i).then(|| t.value(i)));
                        let (l, r) = (l?, r?);
                        Some(keep.value(i) && r >= l && r < l + 10 * S)
                    })
                    .collect();
            }
            Ok(keep)
        };
        StreamJoinPredicates {
            left: self.left_predicate.then(|| id_is_no_multiple_of(7)),
            right: self.right_predicate.then(|| id_is_no_multiple_of(5)),
            residual: (interval || residual).then(|| Arc::new(FnPredicate(pairs)) as _),
        }
    }

    /// The same join as a batch query; `expiry` applies the rule for right rows that expire as they arrive, which only a
    /// left semi join has.
    fn sql(&self, expiry: bool) -> String {
        let [left, right] = [0, 1].map(|side| {
            let null = || "CAST(NULL AS BIGINT)".to_owned();
            // A side without rows still has its columns.
            let mut values = "(0L, 0L, 0L, 0L, false)".to_owned();
            let epochs = self.epochs.iter().zip(1..);
            let rows = epochs.flat_map(|(epoch, n)| {
                let batches = epoch.batches.iter().filter(move |b| b.0 == side);
                batches.flat_map(move |b| b.1.iter().map(move |row| (epoch, n, *row)))
            });
            for (epoch, n, row) in rows {
                // A key of its own, so that an old row matches nothing.
                let key = if row.old { Some(1_000 + row.id) } else { row.key };
                let [k, t] = [key, row.time].map(|v| v.map_or_else(null, |v| format!("{v}L")));
                let expires = self.expires_on_arrival(epoch, row);
                write!(values, ", ({k}, {t}, {}L, {n}L, {expires})", row.id).unwrap();
            }
            format!(
                "(SELECT k, timestamp_micros(t) AS t, id, epoch, expires FROM VALUES {values} AS v(k, t, id, epoch, expires) WHERE id > 0)"
            )
        });
        let mut on = match self.join_type {
            StreamJoinType::FullOuter => "l.k <=> r.k",
            _ => "l.k = r.k",
        }
        .to_owned();
        on += match self.on {
            On::Interval => " AND r.t >= l.t AND r.t < l.t + INTERVAL 10 SECONDS",
            On::Window | On::RawTime => " AND l.t = r.t",
        };
        for (used, condition) in [
            (self.left_predicate, " AND l.id % 7 <> 0"),
            (self.right_predicate, " AND r.id % 5 <> 0"),
            (self.residual, " AND (l.id + r.id) % 3 <> 0"),
            (expiry, " AND (l.epoch <> r.epoch OR NOT r.expires)"),
        ] {
            on += if used { condition } else { "" };
        }
        let (join, right_id) = match self.join_type {
            StreamJoinType::Inner => ("JOIN", "r.id"),
            StreamJoinType::LeftOuter => ("LEFT JOIN", "r.id"),
            StreamJoinType::RightOuter => ("RIGHT JOIN", "r.id"),
            StreamJoinType::FullOuter => ("FULL OUTER JOIN", "r.id"),
            StreamJoinType::LeftSemi => ("LEFT SEMI JOIN", "-1L"),
        };
        format!(
            "SELECT coalesce(l.id, -1L), coalesce({right_id}, -1L) FROM {left} l {join} {right} r ON {on}"
        )
    }

    /// What the stream has to return, sorted.
    async fn expected(&self) -> Vec<(i64, i64)> {
        let semi = self.join_type == StreamJoinType::LeftSemi;
        let mut pairs = run_batch(&self.sql(semi)).await;
        let sides = preserved(self.join_type);
        for (side, _) in sides.iter().enumerate().filter(|(_, kept)| **kept) {
            let held = self
                .rows(side)
                .filter(|row| self.never_returned(side, *row));
            let held: Vec<i64> = held.map(|row| row.id).collect();
            pairs.retain(|&(l, r)| {
                let (id, other) = if side == 0 { (l, r) } else { (r, l) };
                other != NONE || !held.contains(&id)
            });
        }
        pairs.sort_unstable();
        pairs
    }
}

/// Few keys, one of them common, and some NULLs.
fn key(rng: &mut Rng) -> Option<i64> {
    match rng.below(20) {
        0 | 1 => None,
        2..=8 => Some(0),
        n => Some(n),
    }
}

/// A time that is not late: after the late watermark `after`, at most 30 seconds.
fn time(on: On, after: i64, rng: &mut Rng) -> i64 {
    match on {
        On::Interval => {
            let quarter = after + (1 + rng.below(120)) * S / 4;
            quarter + rng.pick(&[0, 0, 0, 0, 0, 0, 1, 999])
        }
        On::Window => (after.div_euclid(10 * S) + 1 + rng.below(3)) * 10 * S,
        On::RawTime => (after.div_euclid(S) + 1 + rng.below(30)) * S,
    }
}

fn id_is_no_multiple_of(n: i64) -> Arc<dyn Predicate> {
    Arc::new(FnPredicate(move |batch: &RecordBatch| {
        let ids = batch.column(2).as_primitive::<Int64Type>();
        Ok(ids.iter().map(|id| id.map(|id| id % n != 0)).collect())
    }))
}

fn timestamp() -> ArrowType {
    ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn batch_of(columns: Vec<ArrayRef>) -> Batch {
    let fields = columns.iter().enumerate();
    let fields = fields.map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true));
    let schema = Schema::new(fields.collect::<Vec<_>>());
    Batch::new(RecordBatch::try_new(Arc::new(schema), columns).unwrap())
}

/// The columns `k`, `t` and `id`, and the flat columns the exchange in front of the join hashes.
fn batches(on: On, rows: &[Row]) -> (Batch, Batch) {
    let key: ArrayRef = Arc::new(rows.iter().map(|r| r.key).collect::<Int64Array>());
    let id: ArrayRef = Arc::new(rows.iter().map(|r| Some(r.id)).collect::<Int64Array>());
    let times = |offset: i64| {
        let times = rows.iter().map(|r| r.time.map(|t| t + offset));
        let times = times.collect::<TimestampMicrosecondArray>();
        Arc::new(times.with_timezone("UTC")) as ArrayRef
    };
    let ends = times(0);
    match on {
        On::Interval => (
            batch_of(vec![Arc::clone(&key), ends, id]),
            batch_of(vec![key]),
        ),
        On::RawTime => (
            batch_of(vec![Arc::clone(&key), Arc::clone(&ends), id]),
            batch_of(vec![key, ends]),
        ),
        On::Window => {
            let field = |name: &str| Field::new(name, timestamp(), true);
            let nulls = ends.nulls().cloned();
            let parts = vec![times(-10 * S), ends];
            let fields = vec![field("start"), field("end")].into();
            let window = StructArray::new(fields, parts.clone(), nulls);
            let mut flat = vec![Arc::clone(&key)];
            flat.extend(parts);
            (batch_of(vec![key, Arc::new(window), id]), batch_of(flat))
        }
    }
}

/// The rows of each task, as the exchange deals them.
fn deal(on: On, rows: &[Row], tasks: u32) -> Vec<Vec<Row>> {
    let keys = batches(on, rows).1;
    let columns: Vec<usize> = (0..keys.data().num_columns()).collect();
    let mut targets = Vec::new();
    stream_targets(&keys, &columns, HashScheme::KeyGroupV1, tasks, &mut targets).unwrap();
    let mut dealt = vec![Vec::new(); usize::try_from(tasks).unwrap()];
    for (row, target) in rows.iter().zip(targets) {
        dealt[usize::try_from(target).unwrap()].push(*row);
    }
    dealt
}

/// One task of the join.
struct Task {
    op: SymmetricJoin,
    local: LocalState,
    returned: Vec<(i64, i64)>,
}

impl Task {
    async fn start(
        schedule: &Schedule,
        partition: u32,
        backend: &Arc<MemoryBackend>,
        restore: Vec<StateSnapshot>,
        bucket_ms: Option<&str>,
    ) -> Self {
        let schema: SchemaRef = batches(schedule.on, &[]).0.data().schema();
        let conf: BTreeMap<String, String> = bucket_ms
            .map(|ms| (BUCKET_MS.to_owned(), ms.to_owned()))
            .into_iter()
            .collect();
        let state = JoinState {
            backend: Arc::clone(backend) as _,
            restore,
        };
        let spec = join_spec(
            &schedule.plan(),
            Arc::clone(&schema),
            schema,
            schedule.predicates(),
            &conf,
            state,
        );
        let op = SymmetricJoin::new(spec.unwrap()).unwrap();
        let context = StreamTaskContext {
            query: QueryId(1),
            task: TaskId {
                fragment: 0,
                partition,
            },
            generation: 1,
            conf: Arc::default(),
            key_groups: key_group_range(partition, schedule.tasks),
            exec: standalone_task_context().unwrap(),
            writer: WriterId([1; 16]),
            released: ReleasedThrough::default(),
        };
        let local = op.local_state(&context).await.unwrap();
        Self {
            op,
            local,
            returned: Vec::new(),
        }
    }

    fn take(&mut self, batch: &Batch) {
        let id = |column: usize, row: usize| {
            let ids = batch.data().columns().get(column)?;
            let ids = ids.as_primitive::<Int64Type>();
            ids.is_valid(row).then(|| ids.value(row))
        };
        for row in 0..batch.num_rows() {
            let pair = (id(2, row).unwrap_or(NONE), id(5, row).unwrap_or(NONE));
            self.returned.push(pair);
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

    async fn push(&mut self, input: usize, batch: &Batch, budget: usize) {
        let input = u32::try_from(input).unwrap();
        loop {
            let step = self
                .op
                .prefetch(input, batch, budget, &mut self.local)
                .await
                .unwrap();
            match self.op.process(input, batch, &mut self.local).unwrap() {
                OperatorOutput::NeedMoreInput(None) => {}
                OperatorOutput::NeedMoreInput(Some(batch)) => self.take(&batch),
                other => panic!("the join returned {other:?}"),
            }
            if step == PrefetchStep::Ready {
                return;
            }
        }
    }
}

/// The rows the stream returned, sorted, and how often it was restored from a checkpoint.
async fn run_stream(schedule: &Schedule, rng: &mut Rng) -> (Vec<(i64, i64)>, usize) {
    const BUCKETS: [Option<&str>; 4] = [None, Some("1000"), Some("7000"), Some("60000")];
    let mut backend = Arc::new(MemoryBackend::new());
    let mut snapshots: Vec<Vec<StateSnapshot>> = Vec::new();
    let mut committed = Vec::new();
    let (mut restores, mut crashes) = (0, rng.below(4));
    let mut next = 0;
    'start: loop {
        if snapshots.is_empty() {
            backend = Arc::new(MemoryBackend::new());
        } else {
            restores += usize::from(next > 0);
        }
        let bucket_ms = rng.pick(&BUCKETS);
        let mut tasks = Vec::new();
        for partition in 0..schedule.tasks {
            let restore = snapshots.get(usize::try_from(partition).unwrap());
            let restore = restore.cloned().unwrap_or_default();
            tasks.push(Task::start(schedule, partition, &backend, restore, bucket_ms).await);
        }
        let mut replay = next;
        while let Some(epoch) = schedule.epochs.get(replay) {
            let id = EpochId(u64::try_from(replay).unwrap());
            let start = EpochContext {
                epoch: id,
                batch_timestamp_us: 0,
                watermark: WatermarkView {
                    for_late_events_us: epoch.late,
                    for_eviction_us: epoch.evict,
                },
            };
            let start = Arc::new(start);
            for task in &mut tasks {
                task.emit(EmitTrigger::EpochStart(Arc::clone(&start))).await;
            }
            for (input, rows) in &epoch.batches {
                if crashes > 0 && rng.chance(6) {
                    crashes -= 1;
                    continue 'start;
                }
                let dealt = deal(schedule.on, rows, schedule.tasks);
                for (task, rows) in tasks.iter_mut().zip(dealt) {
                    if !rows.is_empty() {
                        let budget = rng.pick(&[1, 300, 5_000, usize::MAX]);
                        task.push(*input, &batches(schedule.on, &rows).0, budget)
                            .await;
                    }
                }
            }
            let barrier = EmitTrigger::Barrier(BarrierFrame {
                epoch: id,
                kind: epoch.kind,
            });
            let mut taken = Vec::new();
            for task in &mut tasks {
                taken.extend(task.emit(barrier.clone()).await);
            }
            replay += 1;
            if epoch.kind == BarrierKind::Checkpoint {
                assert_eq!(taken.len(), tasks.len(), "every task has its snapshots");
                snapshots = taken;
                next = replay;
                for task in &mut tasks {
                    committed.append(&mut task.returned);
                }
            }
        }
        committed.sort_unstable();
        return (committed, restores);
    }
}

async fn run_batch(sql: &str) -> Vec<(i64, i64)> {
    let conf = ResolutionConf {
        ansi: true,
        ..Default::default()
    };
    let context = context(MemoryCatalog::default(), conf);
    let options = krishiv_sql::ParserOptions::default();
    let plan = krishiv_sql::parse_and_lower(sql, &options, SourceId(0)).unwrap();
    let plan = DefaultAnalyzer.analyze(&plan, &context).await.unwrap().plan;
    let plan = krishiv_optimizer::optimize(&plan).unwrap();
    let tables = Arc::new(MemoryTables::new());
    let planning = PlanningContext::new(Arc::clone(&tables) as _, Arc::new(Config::new()));
    let plan = DefaultPlanner.plan(&plan, &planning).unwrap();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let pool: Arc<dyn MemoryPool> =
        TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
    let query = QueryContext::new(
        krishiv_exec::QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig {
            seed: Some(1),
            ..Default::default()
        },
        pool.child("q", None),
    );
    let worker = WorkerContext::new(tables as _);
    let runner = QueryRunner::new(executor);
    let mut stream = runner
        .submit(plan, worker, Arc::clone(&query))
        .await
        .unwrap();
    let mut pairs = Vec::new();
    while let Some(batch) = stream.next().await {
        let (batch, _) = batch.unwrap().into_parts();
        let [l, r] = [0, 1].map(|c| batch.column(c).as_primitive::<Int64Type>());
        pairs.extend(l.values().iter().copied().zip(r.values().iter().copied()));
    }
    drop(stream);
    query.finished().await;
    pairs
}

/// The rows of `of` that `other` lacks, of two sorted lists.
fn missing(of: &[(i64, i64)], other: &[(i64, i64)]) -> Vec<(i64, i64)> {
    let mut counts = BTreeMap::new();
    for pair in other {
        *counts.entry(*pair).or_insert(0_usize) += 1;
    }
    let lacks = of.iter().copied().filter(|pair| {
        let left = counts.entry(*pair).or_insert(0);
        let lacks = *left == 0;
        *left = left.saturating_sub(1);
        lacks
    });
    lacks.collect()
}

/// One join type over [`SEEDS`] schedules; the schedules have to reach what this test is about.
async fn batch_equals_stream(on: On, join_type: StreamJoinType) {
    let (mut left_first, mut right_first, mut restored) = (0, 0, 0);
    let mut extended = [0, 0];
    let mut old = [0, 0];
    let mut expired = 0;
    for seed in 0..SEEDS {
        let mut rng = Rng(seed);
        let schedule = Schedule::new(on, join_type, &mut rng);
        let expected = schedule.expected().await;
        let (returned, restores) = run_stream(&schedule, &mut rng).await;
        assert!(
            returned == expected,
            "{on:?} {join_type:?} seed {seed}, {} tasks, predicates {:?}: the stream lacks {:?} and adds {:?}",
            schedule.tasks,
            (
                schedule.left_predicate,
                schedule.right_predicate,
                schedule.residual
            ),
            missing(&expected, &returned),
            missing(&returned, &expected),
        );
        restored += restores;
        if join_type == StreamJoinType::LeftSemi {
            expired += run_batch(&schedule.sql(false)).await.len() - expected.len();
        }
        for (side, old) in old.iter_mut().enumerate() {
            *old += schedule.rows(side).filter(|row| row.old).count();
        }
        for (l, r) in returned {
            match (l, r) {
                (_, NONE) => extended[0] += 1,
                (NONE, _) => extended[1] += 1,
                _ if l < r => left_first += 1,
                _ => right_first += 1,
            }
        }
    }
    assert!(restored > 0, "{on:?} {join_type:?}: no restore");
    assert_eq!(
        old.map(|n| n > 0),
        [on != On::Interval; 2],
        "{on:?} {join_type:?}: old rows"
    );
    if join_type == StreamJoinType::LeftSemi {
        assert!(extended[0] > 0, "{on:?}: no left row matched");
        assert!(
            expired > 0,
            "{on:?}: no left row lost its match to the watermark"
        );
        return;
    }
    assert!(
        left_first > 0 && right_first > 0,
        "{on:?} {join_type:?}: one arrival order only"
    );
    assert_eq!(
        extended.map(|n| n > 0),
        preserved(join_type),
        "{on:?} {join_type:?}"
    );
}

/// One test per join type, so that they run at the same time.
macro_rules! batch_equals_stream {
    ($($module:ident: $on:ident),* $(,)?) => {$(
        mod $module {
            use super::{On, StreamJoinType, batch_equals_stream};

            #[tokio::test]
            async fn inner() {
                batch_equals_stream(On::$on, StreamJoinType::Inner).await;
            }

            #[tokio::test]
            async fn left_outer() {
                batch_equals_stream(On::$on, StreamJoinType::LeftOuter).await;
            }

            #[tokio::test]
            async fn right_outer() {
                batch_equals_stream(On::$on, StreamJoinType::RightOuter).await;
            }

            #[tokio::test]
            async fn full_outer() {
                batch_equals_stream(On::$on, StreamJoinType::FullOuter).await;
            }

            #[tokio::test]
            async fn left_semi() {
                batch_equals_stream(On::$on, StreamJoinType::LeftSemi).await;
            }
        }
    )*};
}

batch_equals_stream! {
    interval: Interval,
    window: Window,
    event_time: RawTime,
}
