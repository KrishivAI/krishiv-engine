// SPDX-License-Identifier: Apache-2.0
//! Batch == stream for the deduplication of a stream (P4-T032): random schedules run through `StreamDedup` over
//! barriers, checkpoints, crashes and one or three tasks. The rows returned are the first row of each key that a batch
//! query over the same rows, without the late ones, returns. The last watermark is behind every row, so the state
//! committed at the end holds only what never expires.
//!
//! `dropDuplicatesWithinWatermark` promises that only for duplicates whose event times are less than the watermark
//! delay apart, and never for a row without an event time (Spark 4.2.0, `tests/spark-golden/streaming/dedup`), so
//! its schedules hold only such rows. What it does with other rows is covered by the operator's own tests.
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, StructArray, TimestampMicrosecondArray};
use arrow_schema::{Field, SchemaRef};
use futures::StreamExt as _;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind, stream_targets};
use krishiv_exec::physical::{
    HashScheme, OperatorId, PhysNode, RangeNode, StreamDedupKey, StreamDedupKind, StreamDedupPlan,
    StreamDedupTime,
};
use krishiv_exec::testing::standalone_task_context;
use krishiv_exec::{LocalState, OperatorOutput};
use krishiv_kernels::hash::routing::key_group_range;
use krishiv_plan::AttrId;
use krishiv_state::{KeyRef, MemoryBackend, Restore, StateBackend as _, StateSnapshot};
use krishiv_stream::dedup::StreamDedup;
use krishiv_stream::dedup::lower::{dedup_spec, dedup_state_names};
use krishiv_stream::state_layout::{OperatorLayout, RestoreFrom};
use krishiv_stream::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp as _, StreamTaskContext};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, QueryId, TaskId, WatermarkView};

mod stream_oracle;
use stream_oracle::{NO_WATERMARK, Rng, S, START, batch_of, run_batch, timestamp};

const SEEDS: u64 = 24;
const DELAY: i64 = 10 * S;
/// The key that is NULL.
const NULL_KEY: i64 = -1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum On {
    /// `dropDuplicates("k")`: a key is remembered for ever.
    Key,
    /// `dropDuplicates("k", "t")`.
    KeyTime,
    /// `dropDuplicates("k", "window")`, of ten seconds.
    KeyWindow,
    /// `dropDuplicatesWithinWatermark("k")`.
    Within,
}

#[derive(Debug, Clone, Copy)]
struct Row {
    key: Option<i64>,
    /// Microseconds; the end of the window for [`On::KeyWindow`].
    time: Option<i64>,
    /// Ids are given in arrival order.
    id: i64,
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
}

struct Schedule {
    on: On,
    tasks: u32,
    epochs: Vec<Epoch>,
}

impl Schedule {
    fn new(on: On, rng: &mut Rng) -> Self {
        let tasks = rng.pick(&[1, 3]);
        let mut epochs = Vec::new();
        let (mut late, mut evict, mut id) = (NO_WATERMARK, NO_WATERMARK, 0);
        // The first time of each key of a within-watermark schedule; its rows are less than the delay after it.
        let mut bases = Vec::new();
        for _ in 0..8 {
            let mut batches = Vec::new();
            for _ in 0..rng.below(4) {
                let rows = (0..1 + rng.below(30)).map(|_| {
                    id += 1;
                    let (key, time) = match on {
                        On::Within => within(late, &mut bases, rng),
                        _ => (key(rng), time(on, late, rng)),
                    };
                    Row { key, time, id }
                });
                batches.push(rows.collect());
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
        Self { on, tasks, epochs }
    }

    fn plan(&self) -> StreamDedupPlan {
        let key = |column, field, data_type| StreamDedupKey {
            column,
            field,
            data_type,
        };
        let mut keys = vec![key(0, None, DataType::Long)];
        match self.on {
            On::Key | On::Within => {}
            On::KeyTime => keys.push(key(1, None, DataType::Timestamp)),
            On::KeyWindow => {
                keys.extend([0, 1].map(|field| key(1, Some(field), DataType::Timestamp)));
            }
        }
        StreamDedupPlan {
            operator_id: OperatorId(0),
            input: Box::new(PhysNode::Range(RangeNode {
                start: 0,
                end: 1,
                step: 1,
                num_slices: None,
                output: AttrId(0),
            })),
            keys,
            time: Some(StreamDedupTime {
                column: 1,
                window: self.on == On::KeyWindow,
            }),
            kind: match self.on {
                On::Within => StreamDedupKind::WithinWatermark { delay_us: DELAY },
                _ => StreamDedupKind::Keys,
            },
        }
    }

    /// The rows that are not late.
    fn rows(&self) -> impl Iterator<Item = Row> {
        let rows = |epoch: &Epoch| {
            let rows = epoch.batches.iter().flatten().copied();
            rows.filter(|row| !epoch.is_late(row)).collect::<Vec<_>>()
        };
        self.epochs.iter().flat_map(rows)
    }

    /// The entries that no watermark removes: every key alone, and with the event time those whose time is NULL.
    fn entries_kept(&self) -> usize {
        let rows = self.rows().filter(|row| match self.on {
            On::Key => true,
            On::KeyTime => row.time.is_none(),
            On::KeyWindow | On::Within => false,
        });
        rows.map(|row| row.key).collect::<BTreeSet<_>>().len()
    }

    /// The key and id of the first row of each key, sorted.
    async fn expected(&self) -> Vec<(i64, i64)> {
        // A query without rows still has its columns.
        let mut values = "(0L, 0L, 0L)".to_owned();
        for row in self.rows() {
            let [k, t] = [row.key, row.time]
                .map(|v| v.map_or_else(|| "CAST(NULL AS BIGINT)".to_owned(), |v| format!("{v}L")));
            write!(values, ", ({k}, {t}, {}L)", row.id).unwrap();
        }
        let by = match self.on {
            On::Key | On::Within => "k",
            On::KeyTime | On::KeyWindow => "k, t",
        };
        let mut rows = run_batch(&format!(
            "SELECT coalesce(k, -1L), min(id) FROM VALUES {values} AS v(k, t, id) WHERE id > 0 GROUP BY {by}"
        ))
        .await;
        rows.sort_unstable();
        rows
    }
}

/// Few keys, one of them common, and some NULLs.
fn key(rng: &mut Rng) -> Option<i64> {
    match rng.below(20) {
        0 | 1 => None,
        2..=8 => Some(0),
        n => Some(n % 6),
    }
}

/// A time at most 30 seconds after the late watermark and now and then late; few of them, so that keys repeat.
fn time(on: On, late: i64, rng: &mut Rng) -> Option<i64> {
    let after = late.max(START);
    if on != On::KeyWindow && rng.chance(8) {
        // `window(t)` filters out NULL times.
        return None;
    }
    let step = if on == On::KeyWindow { 10 * S } else { 2 * S };
    let steps = rng.below(30 * S / step + 1) - i64::from(rng.chance(15)) * 3;
    Some((after.div_euclid(step) + steps) * step)
}

/// A key seen before, or a new one, and a time less than the delay after the key's first.
fn within(late: i64, bases: &mut Vec<i64>, rng: &mut Rng) -> (Option<i64>, Option<i64>) {
    let known = i64::try_from(bases.len()).unwrap();
    let key = if known == 0 || rng.chance(25) {
        bases.push(late.max(START) + (rng.below(80) - 10) * S / 4);
        known
    } else {
        // Mostly one of the newest.
        known - 1 - rng.below(known.min(12))
    };
    let base = bases[usize::try_from(key).unwrap()];
    let time = base + rng.pick(&[0, 1, S, 5 * S, DELAY - 1]);
    ((key > 0).then_some(key), Some(time))
}

/// The columns `k`, `t` and `id`, and the flat columns the exchange in front of the operator hashes.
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
        On::Key | On::Within => (
            batch_of(vec![Arc::clone(&key), ends, id]),
            batch_of(vec![key]),
        ),
        On::KeyTime => (
            batch_of(vec![Arc::clone(&key), Arc::clone(&ends), id]),
            batch_of(vec![key, ends]),
        ),
        On::KeyWindow => {
            let field = |name: &str| Field::new(name, timestamp(), true);
            let parts = vec![times(-10 * S), ends];
            let fields = vec![field("start"), field("end")].into();
            let window = StructArray::new(fields, parts.clone(), None);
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

struct Task {
    op: StreamDedup,
    local: LocalState,
    returned: Vec<(i64, i64)>,
}

impl Task {
    async fn start(
        schedule: &Schedule,
        partition: u32,
        backend: &Arc<MemoryBackend>,
        restore: Vec<StateSnapshot>,
    ) -> Self {
        let schema: SchemaRef = batches(schedule.on, &[]).0.data().schema();
        let backend = Arc::clone(backend);
        let layout = layout(schedule);
        let spec = dedup_spec(
            &schedule.plan(),
            schema,
            backend,
            layout,
            RestoreFrom::for_tests(&restore),
        )
        .unwrap();
        let op = StreamDedup::new(spec).unwrap();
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
        let [keys, ids] = [0, 2].map(|c| batch.data().column(c).as_primitive::<Int64Type>());
        for (key, id) in keys.iter().zip(ids) {
            self.returned.push((key.unwrap_or(NULL_KEY), id.unwrap()));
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
                OperatorOutput::NeedMoreInput(Some(batch)) => self.take(&batch),
                other => panic!("the deduplication returned {other:?}"),
            }
            if step == PrefetchStep::Ready {
                return;
            }
        }
    }
}

/// The places of the states of the schedule's operator.
fn layout(schedule: &Schedule) -> OperatorLayout {
    let names = dedup_state_names(&schedule.plan()).unwrap();
    let names = names.iter().map(String::as_str);
    OperatorLayout::assign(names, &BTreeMap::new(), &mut 0).unwrap()
}

/// The entries of all the states in `snapshots`.
async fn committed_entries(
    schedule: &Schedule,
    backend: &MemoryBackend,
    snapshots: &[Vec<StateSnapshot>],
) -> usize {
    let slots = layout(schedule).slots();
    let mut entries = 0;
    for snapshot in snapshots.iter().flatten() {
        let groups = snapshot.groups.clone();
        let state = backend.open(
            &snapshot.namespace,
            1,
            groups,
            &slots,
            Restore::for_tests(std::slice::from_ref(snapshot)),
        );
        let state = state.await.unwrap();
        // Above every key: they start with their key group.
        let end = [0xff; 64];
        let mut found = state.scan_range(KeyRef(&[]), KeyRef(&end), EpochId(u64::MAX));
        while let Some(entry) = found.next().await {
            entry.unwrap();
            entries += 1;
        }
    }
    entries
}

/// The rows the stream returned, sorted, how often it was restored from a checkpoint, and the entries it left.
async fn run_stream(schedule: &Schedule, rng: &mut Rng) -> (Vec<(i64, i64)>, usize, usize) {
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
                let dealt = deal(schedule.on, rows, schedule.tasks);
                for (task, rows) in tasks.iter_mut().zip(dealt) {
                    if !rows.is_empty() {
                        let budget = rng.pick(&[1, 300, 5_000, usize::MAX]);
                        task.push(&batches(schedule.on, &rows).0, budget).await;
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
        let entries = committed_entries(schedule, &backend, &snapshots).await;
        return (committed, restores, entries);
    }
}

async fn batch_equals_stream(on: On) {
    let (mut restored, mut late, mut duplicates) = (0, 0, 0);
    for seed in 0..SEEDS {
        let mut rng = Rng(seed);
        let schedule = Schedule::new(on, &mut rng);
        let expected = schedule.expected().await;
        let (returned, restores, entries) = run_stream(&schedule, &mut rng).await;
        let missing = |of: &[(i64, i64)], other: &[(i64, i64)]| {
            let rows = of.iter().filter(|row| !other.contains(row));
            rows.copied().collect::<Vec<_>>()
        };
        assert!(
            returned == expected,
            "{on:?} seed {seed}, {} tasks: the stream lacks {:?} and adds {:?}",
            schedule.tasks,
            missing(&expected, &returned),
            missing(&returned, &expected),
        );
        assert_eq!(
            entries,
            schedule.entries_kept(),
            "{on:?} seed {seed}: the entries left"
        );
        restored += restores;
        duplicates += schedule.rows().count() - returned.len();
        for epoch in &schedule.epochs {
            let rows = epoch.batches.iter().flatten();
            late += rows.filter(|row| epoch.is_late(row)).count();
        }
    }
    assert!(restored > 0, "{on:?}: no restore");
    assert!(late > 0, "{on:?}: no late row");
    assert!(duplicates > 0, "{on:?}: no duplicate");
}

#[tokio::test]
async fn key_alone() {
    batch_equals_stream(On::Key).await;
}

#[tokio::test]
async fn key_and_event_time() {
    batch_equals_stream(On::KeyTime).await;
}

#[tokio::test]
async fn key_and_window() {
    batch_equals_stream(On::KeyWindow).await;
}

#[tokio::test]
async fn within_watermark() {
    batch_equals_stream(On::Within).await;
}
