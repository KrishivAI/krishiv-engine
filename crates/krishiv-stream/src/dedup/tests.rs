// SPDX-License-Identifier: Apache-2.0
//! The deduplication over barriers, restores, more tasks and a full pool, and against a reference.

use krishiv_types::stream::QueryId;
use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow_schema::{Field, Schema, TimeUnit};
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::key::{slot_end, slot_start};
use krishiv_state::{MemoryBackend, StateSlot, StateSnapshot, ValueSchemaId};
use krishiv_types::stream::{EpochContext, TaskId};
use proptest::prelude::*;

use super::*;
use crate::state_layout::{RestoreFrom, test_layout};

mod goldens;

const SECOND: i64 = 1_000_000;

/// A row of the tests: key, event time in seconds, value.
type Row<'a> = (Option<&'a str>, Option<i64>, &'a str);

fn time_type() -> arrow_schema::DataType {
    arrow_schema::DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", arrow_schema::DataType::Utf8, true),
        Field::new("t", time_type(), true),
        Field::new("v", arrow_schema::DataType::Utf8, true),
    ]))
}

fn rows(rows: &[Row<'_>]) -> RecordBatch {
    let keys: StringArray = rows.iter().map(|r| r.0).collect();
    let times: TimestampMicrosecondArray = rows.iter().map(|r| r.1.map(|t| t * SECOND)).collect();
    let values: StringArray = rows.iter().map(|r| Some(r.2)).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(keys),
        Arc::new(times.with_timezone("UTC")),
        Arc::new(values),
    ];
    RecordBatch::try_new(schema(), columns).expect("a batch")
}

fn part(ordinal: usize, data_type: DataType) -> DedupKeyPart {
    DedupKeyPart {
        ordinal,
        field: None,
        data_type,
    }
}

/// The places of the states of a dedup of `kind` on `keys`.
fn layout_of(keys: &[DedupKeyPart], kind: DedupKind) -> OperatorLayout {
    let types: Vec<DataType> = keys.iter().map(|key| key.data_type.clone()).collect();
    test_layout(&StreamDedup::state_names(&types, kind).expect("the names"))
}

/// `dropDuplicates` on `k`, or on `k` and `t`.
fn keys_spec(backend: &Arc<MemoryBackend>, time_in_key: bool) -> StreamDedupSpec {
    let mut keys = vec![part(0, DataType::String)];
    if time_in_key {
        keys.push(part(1, DataType::Timestamp));
    }
    let layout = layout_of(&keys, DedupKind::Keys);
    StreamDedupSpec {
        operator: StateOperatorId(3),
        schema: schema(),
        keys,
        time: Some(DedupTime {
            ordinal: 1,
            window: false,
        }),
        kind: DedupKind::Keys,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout,
        restore: None,
    }
}

/// `dropDuplicatesWithinWatermark` on `k` with a delay of 10 seconds.
fn within_spec(backend: &Arc<MemoryBackend>) -> StreamDedupSpec {
    let keys = keys_spec(backend, false);
    let kind = DedupKind::WithinWatermark {
        delay_us: 10 * SECOND,
    };
    StreamDedupSpec {
        kind,
        layout: layout_of(&keys.keys, kind),
        ..keys
    }
}

fn context(memory: Option<usize>, key_groups: Range<u32>) -> StreamTaskContext {
    let exec = match memory {
        Some(limit) => limited_task_context(limit),
        None => standalone_task_context(),
    };
    StreamTaskContext {
        query: QueryId(1),
        released: crate::ReleasedThrough::default(),
        writer: crate::WriterId([1; 16]),
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation: 0,
        conf: Arc::default(),
        key_groups,
        exec: exec.expect("a task context"),
    }
}

/// One task of the operator, driven epoch by epoch.
struct Run {
    op: StreamDedup,
    local: LocalState,
    epoch: u64,
}

impl Run {
    async fn new(spec: StreamDedupSpec) -> Self {
        Self::with(spec, None, 0..KEY_GROUPS).await
    }

    async fn with(spec: StreamDedupSpec, memory: Option<usize>, groups: Range<u32>) -> Self {
        let op = StreamDedup::new(spec).expect("an operator");
        let local = op
            .local_state(&context(memory, groups))
            .await
            .expect("a task");
        Self {
            op,
            local,
            epoch: 0,
        }
    }

    fn task(&mut self) -> &mut DedupTask {
        task_of(&mut self.local).expect("the task")
    }

    async fn emit(&mut self, trigger: EmitTrigger) -> Result<EmitStep> {
        self.op.emit(&trigger, &mut self.local).await
    }

    /// Starts the next epoch with its late and eviction watermarks in microseconds.
    async fn begin_us(&mut self, late: i64, evict: i64) {
        self.epoch += 1;
        let epoch = EpochContext {
            epoch: EpochId(self.epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkView {
                for_late_events_us: late,
                for_eviction_us: evict,
            },
        };
        self.emit(EmitTrigger::EpochStart(Arc::new(epoch)))
            .await
            .expect("an epoch");
    }

    async fn begin(&mut self, seconds: i64) {
        self.begin_us(seconds * SECOND, seconds * SECOND).await;
    }

    async fn try_push(&mut self, batch: RecordBatch) -> Result<OperatorOutput> {
        let batch = Batch::new(batch);
        self.op
            .prefetch(0, &batch, 1 << 20, &mut self.local)
            .await?;
        self.op.process(0, &batch, &mut self.local)
    }

    async fn push_batch(&mut self, batch: RecordBatch) -> Option<RecordBatch> {
        match self.try_push(batch).await.expect("a processed batch") {
            OperatorOutput::NeedMoreInput(out) => out.map(|batch| batch.data().clone()),
            _ => panic!("the operator wants something else"),
        }
    }

    /// The values that passed.
    async fn push(&mut self, input: &[Row<'_>]) -> Vec<String> {
        self.push_values(rows(input)).await
    }

    async fn push_points(&mut self, input: &[(i64, i64, &str)]) -> Vec<String> {
        self.push_values(points(input)).await
    }

    async fn push_values(&mut self, batch: RecordBatch) -> Vec<String> {
        let out = self.push_batch(batch).await;
        out.map_or_else(Vec::new, |batch| {
            batch
                .column(2)
                .as_string::<i32>()
                .iter()
                .flatten()
                .map(String::from)
                .collect()
        })
    }

    async fn barrier(&mut self, kind: BarrierKind) -> Option<Vec<StateSnapshot>> {
        let frame = BarrierFrame {
            epoch: EpochId(self.epoch),
            kind,
        };
        match self
            .emit(EmitTrigger::Barrier(frame))
            .await
            .expect("a barrier")
        {
            EmitStep::Done(snapshots) => snapshots,
            _ => panic!("a deduplication emits nothing at a barrier"),
        }
    }

    async fn checkpoint(&mut self) -> Vec<StateSnapshot> {
        self.barrier(BarrierKind::Checkpoint)
            .await
            .expect("snapshots")
    }

    /// The live entries: committed ones that were not evicted, and the waiting ones.
    async fn entries(&mut self) -> usize {
        let evicts = self.op.evicts();
        let within = self.op.spec.kind != DedupKind::Keys;
        let task = self.task();
        let mut keys = BTreeSet::new();
        let evicted_us = task.evicted_us;
        for group in task.groups.clone() {
            let group = KeyGroup::new(group).expect("a group");
            let place = task.entries.place;
            let (from, to) = (slot_start(group, place.slot), slot_end(group, place.slot));
            let mut found = task
                .handle
                .scan_range(KeyRef(&from), KeyRef(&to), LAST_COMMIT);
            while let Some(entry) = found.next().await {
                let (key, value) = entry.expect("an entry");
                let until = if within {
                    expiry_of(place, &value).expect("an expiry")
                } else {
                    let time = key[4..12].try_into().expect("eight bytes");
                    krishiv_state::key::decode_ordered_i64(time)
                };
                if !evicts || until > evicted_us {
                    keys.insert(key);
                }
            }
            drop(found);
            for key in task
                .entries
                .overlay
                .keys()
                .filter(|key| key.starts_with(&from))
            {
                keys.insert(key.clone());
            }
        }
        keys.len()
    }
}

#[tokio::test]
async fn the_first_row_of_a_key_passes_over_batches_barriers_and_checkpoints() {
    let mut run = Run::new(keys_spec(&Arc::new(MemoryBackend::new()), false)).await;
    run.begin_us(i64::MIN, i64::MIN).await;
    assert_eq!(
        run.push(&[
            (Some("a"), Some(1), "a1"),
            (Some("a"), Some(2), "a2"),
            (None, None, "n1")
        ])
        .await,
        ["a1", "n1"]
    );
    assert_eq!(
        run.push(&[(Some("a"), Some(3), "a3"), (None, Some(9), "n2")])
            .await,
        [""; 0]
    );
    assert!(run.barrier(BarrierKind::EpochOnly).await.is_none());
    run.begin(100).await;
    assert_eq!(
        run.push(&[(Some("a"), Some(101), "a4"), (Some("b"), Some(101), "b1")])
            .await,
        ["b1"]
    );
    assert_eq!(run.checkpoint().await.len(), 1);
    assert_eq!(
        run.task().memory.size(),
        0,
        "a checkpoint returns the memory of what it wrote"
    );
    run.begin(200).await;
    assert_eq!(
        run.push(&[(Some("a"), Some(201), "a5"), (Some("b"), Some(202), "b2")])
            .await,
        [""; 0]
    );
    assert_eq!(run.entries().await, 3);
    let counters = run.op.counters(&mut run.local).expect("the task");
    assert_eq!(
        counters,
        DedupCounters {
            late_rows: 0,
            duplicate_rows: 6,
            stored_rows: 3
        }
    );
}

#[tokio::test]
async fn an_expired_entry_is_gone_before_and_after_the_checkpoint_that_deletes_it() {
    for checkpoint_first in [false, true] {
        let backend = Arc::new(MemoryBackend::new());
        let mut run = Run::new(within_spec(&backend)).await;
        run.begin_us(i64::MIN, i64::MIN).await;
        // `a` expires at 11, `b` at 30.
        assert_eq!(
            run.push(&[(Some("a"), Some(1), "a1"), (Some("b"), Some(20), "b1")])
                .await
                .len(),
            2
        );
        if checkpoint_first {
            assert_eq!(run.checkpoint().await.len(), 1);
        } else {
            run.barrier(BarrierKind::EpochOnly).await;
        }
        run.begin(11).await;
        // The epoch's own watermark evicts at its end.
        assert_eq!(run.push(&[(Some("a"), Some(12), "a2")]).await, [""; 0]);
        run.barrier(BarrierKind::EpochOnly).await;
        assert_eq!(run.entries().await, 1);
        run.begin(11).await;
        // The new entry expires at 23, though the committed one is still to be deleted.
        assert_eq!(
            run.push(&[(Some("a"), Some(13), "a3"), (Some("b"), Some(21), "b2")])
                .await,
            ["a3"]
        );
        run.checkpoint().await;
        assert_eq!(run.entries().await, 2);
        run.begin(22).await;
        assert_eq!(run.push(&[(Some("a"), Some(40), "a4")]).await, [""; 0]);
        run.checkpoint().await;
        run.begin(23).await;
        run.checkpoint().await;
        assert_eq!(
            run.entries().await,
            1,
            "only b is left (checkpoint first: {checkpoint_first})"
        );
        run.begin(23).await;
        assert_eq!(run.push(&[(Some("a"), Some(41), "a5")]).await, ["a5"]);
    }
}

#[tokio::test]
async fn late_rows_are_dropped_and_rows_without_a_time_are_not_late() {
    let mut run = Run::new(keys_spec(&Arc::new(MemoryBackend::new()), true)).await;
    run.begin(20).await;
    let input = [
        (Some("a"), Some(20), "late"),
        (Some("a"), Some(21), "a"),
        (Some("a"), None, "n"),
    ];
    assert_eq!(run.push(&input).await, ["a", "n"]);
    assert_eq!(run.task().counters.late_rows, 1);
    run.checkpoint().await;
    run.begin(50).await;
    run.checkpoint().await;
    assert_eq!(
        run.entries().await,
        1,
        "an entry without a time is never evicted"
    );
}

#[tokio::test]
async fn a_restored_task_and_two_smaller_ones_drop_the_same_rows() {
    for within in [false, true] {
        let backend = Arc::new(MemoryBackend::new());
        let spec = if within {
            within_spec(&backend)
        } else {
            keys_spec(&backend, false)
        };
        let names: Vec<String> = (0..200).map(|i| format!("k{i}")).collect();
        let input: Vec<Row<'_>> = names
            .iter()
            .map(|k| (Some(k.as_str()), Some(30), "x"))
            .collect();
        let mut run = Run::new(spec.clone()).await;
        run.begin(1).await;
        assert_eq!(run.push(&input).await.len(), 200);
        let restore = run.checkpoint().await;

        let half = KEY_GROUPS / 2;
        let mut passed = 0;
        for groups in [0..half, half..KEY_GROUPS] {
            let spec = StreamDedupSpec {
                restore: RestoreFrom::for_tests(&restore),
                ..spec.clone()
            };
            let mut run = Run::with(spec, None, groups.clone()).await;
            run.epoch = 1;
            let mine: Vec<Row<'_>> = input
                .iter()
                .filter(|row| {
                    let key: ArrayRef = Arc::new(StringArray::from(vec![row.0]));
                    let group = run.op.encoder.key_groups(&[key], 1).expect("a group")[0];
                    groups.contains(&u32::from(group))
                })
                .copied()
                .collect();
            assert!(!mine.is_empty() && mine.len() < 200);
            run.begin(2).await;
            assert_eq!(run.push(&mine).await, [""; 0], "within: {within}");
            run.checkpoint().await;
            // At 40 the entries of the other kind expire.
            run.begin(40).await;
            run.checkpoint().await;
            run.begin(40).await;
            let later: Vec<Row<'_>> = mine.iter().map(|r| (r.0, Some(50), "y")).collect();
            passed += run.push(&later).await.len();
        }
        assert_eq!(passed, if within { 200 } else { 0 });
    }
}

/// Points resent by an at-least-once source: `(series hash, seconds, value)`.
fn points(points: &[(i64, i64, &str)]) -> RecordBatch {
    let hashes: Int64Array = points.iter().map(|p| Some(p.0)).collect();
    let times: TimestampMicrosecondArray = points.iter().map(|p| Some(p.1 * SECOND)).collect();
    let values: StringArray = points.iter().map(|p| Some(p.2)).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(hashes),
        Arc::new(times.with_timezone("UTC")),
        Arc::new(values),
    ];
    RecordBatch::try_new(points_schema(), columns).expect("a batch")
}

fn points_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("series_hash", arrow_schema::DataType::Int64, true),
        Field::new("t", time_type(), true),
        Field::new("v", arrow_schema::DataType::Utf8, true),
    ]))
}

/// A table of metric points is deduplicated by time and a 64-bit hash of the series' name and attributes: a resent
/// point drops, also after a restart, and series that share a time stay. The time alone merges the series.
#[tokio::test]
async fn a_resent_point_drops_and_series_with_the_same_time_stay() {
    let (cpu_a, cpu_b, disk) = (i64::MIN + 7, -1, i64::MAX);
    // Eight points of three series at three times, and three resends: in the batch, in the next one, after a restart.
    let first = [
        (cpu_a, 30, "a30"),
        (cpu_b, 30, "b30"),
        (cpu_a, 30, "a30 resent"),
        (disk, 30, "d30"),
    ];
    let second = [
        (cpu_a, 40, "a40"),
        (cpu_b, 30, "b30 resent"),
        (cpu_b, 40, "b40"),
    ];
    let replayed = [
        (disk, 30, "d30 resent"),
        (disk, 40, "d40"),
        (cpu_a, 50, "a50"),
        (cpu_b, 50, "b50"),
    ];
    let time = part(1, DataType::Timestamp);
    let by_series = ["a30", "b30", "d30", "a40", "b40", "d40", "a50", "b50"];
    let cases = [
        (vec![time.clone(), part(0, DataType::Long)], &by_series[..]),
        (vec![time], &["a30", "a40", "a50"][..]),
    ];
    for (keys, expected) in cases {
        for within in [false, true] {
            let backend = Arc::new(MemoryBackend::new());
            let spec = StreamDedupSpec {
                schema: points_schema(),
                keys: keys.clone(),
                ..if within {
                    within_spec(&backend)
                } else {
                    keys_spec(&backend, true)
                }
            };
            let mut run = Run::new(spec.clone()).await;
            run.begin(1).await;
            let mut passed = run.push_points(&first).await;
            passed.extend(run.push_points(&second).await);
            let restore = run.checkpoint().await;

            let mut run = Run::new(StreamDedupSpec {
                restore: RestoreFrom::for_tests(&restore),
                ..spec
            })
            .await;
            run.epoch = 1;
            run.begin(2).await;
            passed.extend(run.push_points(&replayed).await);
            assert_eq!(passed, expected, "within: {within}");
        }
    }
}

#[tokio::test]
async fn one_task_restores_the_state_of_two() {
    for within in [false, true] {
        let backend = Arc::new(MemoryBackend::new());
        let spec = if within {
            within_spec(&backend)
        } else {
            keys_spec(&backend, false)
        };
        let names: Vec<String> = (0..200).map(|i| format!("k{i}")).collect();
        let input: Vec<Row<'_>> = names
            .iter()
            .map(|k| (Some(k.as_str()), Some(30), "x"))
            .collect();
        let half = KEY_GROUPS / 2;
        let mut restore = Vec::new();
        for groups in [0..half, half..KEY_GROUPS] {
            let mut run = Run::with(spec.clone(), None, groups.clone()).await;
            let mine: Vec<Row<'_>> = input
                .iter()
                .filter(|row| {
                    let key: ArrayRef = Arc::new(StringArray::from(vec![row.0]));
                    let group = run.op.encoder.key_groups(&[key], 1).expect("a group")[0];
                    groups.contains(&u32::from(group))
                })
                .copied()
                .collect();
            assert!(!mine.is_empty() && mine.len() < 200);
            run.begin(1).await;
            assert_eq!(run.push(&mine).await.len(), mine.len());
            restore.extend(run.checkpoint().await);
        }
        assert_eq!(restore.len(), 2);

        // One of the two tasks' snapshots does not cover all key groups.
        let first = restore.iter().filter(|s| s.groups.start == 0).cloned();
        let first: Vec<_> = first.collect();
        let partial = StreamDedupSpec {
            restore: RestoreFrom::for_tests(&first),
            ..spec.clone()
        };
        let op = StreamDedup::new(partial).expect("an operator");
        let started = op.local_state(&context(None, 0..KEY_GROUPS)).await;
        assert!(started.is_err(), "within: {within}");

        let mut run = Run::new(StreamDedupSpec {
            restore: RestoreFrom::for_tests(&restore),
            ..spec
        })
        .await;
        run.epoch = 1;
        run.begin(2).await;
        assert_eq!(run.push(&input).await, [""; 0], "within: {within}");
        let new = run.push(&[(Some("new"), Some(30), "new")]).await;
        assert_eq!(new, ["new"], "within: {within}");
    }
}

#[tokio::test]
async fn a_full_pool_asks_for_memory_and_changes_nothing() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::with(within_spec(&backend), Some(64), 0..KEY_GROUPS).await;
    run.begin(1).await;
    let input = rows(&[(Some("a"), Some(5), "a"), (Some("b"), Some(5), "b")]);
    match run.try_push(input.clone()).await.expect("an answer") {
        OperatorOutput::NeedMemory { bytes } => assert!(bytes > 64),
        _ => panic!("two entries do not fit 64 bytes"),
    }
    let task = run.task();
    assert!(task.cursor.is_some() && task.entries.overlay.is_empty());
    assert_eq!(task.counters, DedupCounters::default());
    // The driver offers the batch again without another prefetch.
    let again = run
        .op
        .process(0, &Batch::new(input), &mut run.local)
        .expect("an answer");
    assert!(matches!(again, OperatorOutput::NeedMemory { .. }));
}

#[tokio::test]
async fn an_empty_batch_passes_nothing() {
    let mut run = Run::new(within_spec(&Arc::new(MemoryBackend::new()))).await;
    run.begin(1).await;
    assert_eq!(run.push(&[]).await, [""; 0]);
    assert_eq!(run.checkpoint().await.len(), 1);
}

#[tokio::test]
async fn calls_out_of_order_are_errors() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(within_spec(&backend)).await;
    let input = rows(&[(Some("a"), Some(5), "a")]);
    assert!(run.try_push(input.clone()).await.is_err(), "no epoch");
    run.begin(1).await;
    let batch = Batch::new(input);
    assert!(
        run.op.process(0, &batch, &mut run.local).is_err(),
        "no prefetch"
    );
    run.op
        .prefetch(0, &batch, 1, &mut run.local)
        .await
        .expect("a prefetch");
    let frame = BarrierFrame {
        epoch: EpochId(run.epoch),
        kind: BarrierKind::EpochOnly,
    };
    assert!(
        run.emit(EmitTrigger::Barrier(frame)).await.is_err(),
        "inside a batch"
    );
    run.op.process(0, &batch, &mut run.local).expect("a batch");
    let frame = BarrierFrame {
        epoch: EpochId(9),
        kind: BarrierKind::EpochOnly,
    };
    assert!(
        run.emit(EmitTrigger::Barrier(frame)).await.is_err(),
        "another epoch"
    );
}

#[test]
fn a_spec_that_does_not_fit_is_refused() {
    let backend = Arc::new(MemoryBackend::new());
    let good = within_spec(&backend);
    assert!(
        StreamDedup::new(StreamDedupSpec {
            keys: Vec::new(),
            ..good.clone()
        })
        .is_err()
    );
    assert!(
        StreamDedup::new(StreamDedupSpec {
            time: None,
            ..good.clone()
        })
        .is_err()
    );
    let keys = vec![part(3, DataType::String)];
    assert!(StreamDedup::new(StreamDedupSpec { keys, ..good }).is_err());
}

#[test]
fn a_damaged_entry_is_an_error() {
    let place = StatePlace {
        slot: StateSlot(6),
        value_schema: ValueSchemaId(0),
    };
    let expiry = |value: &[u8]| expiry_of(place, value);
    assert_eq!(expiry(&expiry_value(place, -7)).expect("an expiry"), -7);
    assert!(expiry(&[]).is_err());
    assert!(expiry(&[0, 0, 0, 1]).is_err());
    assert!(expiry(&[1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]).is_err());
}

/// What Spark does, one row at a time over a map from the key to its expiry.
fn reference(
    kind: DedupKind,
    time_in_key: bool,
    state: &mut BTreeMap<(Option<u8>, Option<i64>), i64>,
    watermark: i64,
    input: &[(Option<u8>, Option<i64>)],
) -> Vec<usize> {
    let mut passed = Vec::new();
    for (at, &(key, time)) in input.iter().enumerate() {
        if time.is_some_and(|t| t <= watermark) {
            continue;
        }
        let state_key = (key, time.filter(|_| time_in_key));
        let expires = match kind {
            DedupKind::WithinWatermark { delay_us } => time.unwrap_or(0) + delay_us / SECOND,
            DedupKind::Keys => state_key.1.unwrap_or(i64::MAX),
        };
        if let std::collections::btree_map::Entry::Vacant(entry) = state.entry(state_key) {
            entry.insert(expires);
            passed.push(at);
        }
    }
    state.retain(|_, expires| *expires > watermark);
    passed
}

type Epochs = Vec<(i64, bool, Vec<(Option<u8>, Option<i64>)>)>;

fn epochs() -> impl Strategy<Value = Epochs> {
    let row = (
        prop::option::weighted(0.9, 0u8..6),
        prop::option::weighted(0.9, 0i64..80),
    );
    prop::collection::vec(
        (0i64..12, any::<bool>(), prop::collection::vec(row, 0..12)),
        1..12,
    )
}

/// Runs `epochs` through the operator and through [`reference`], restarting at every checkpoint.
/// `shape`: 0 a key without the time, 1 with it, 2 within the watermark.
fn check_against_the_reference(shape: u8, epochs: Epochs) -> Result<(), TestCaseError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|e| TestCaseError::fail(e.to_string()))?;
    runtime.block_on(async {
        let backend = Arc::new(MemoryBackend::new());
        let spec = match shape {
            0 => keys_spec(&backend, false),
            1 => keys_spec(&backend, true),
            _ => within_spec(&backend),
        };
        let kind = spec.kind;
        let mut run = Run::new(spec.clone()).await;
        let mut state = BTreeMap::new();
        let mut watermark = 0;
        for (step, checkpoint, input) in epochs {
            watermark += step;
            run.begin(watermark).await;
            let texts: Vec<(Option<String>, Option<i64>, String)> = input
                .iter()
                .enumerate()
                .map(|(at, (k, t))| (k.map(|k| k.to_string()), *t, at.to_string()))
                .collect();
            let batch: Vec<Row<'_>> = texts
                .iter()
                .map(|(k, t, v)| (k.as_deref(), *t, v.as_str()))
                .collect();
            let expected = reference(kind, shape == 1, &mut state, watermark, &input);
            let expected: Vec<String> = expected.iter().map(ToString::to_string).collect();
            prop_assert_eq!(run.push(&batch).await, expected);
            if checkpoint {
                // A restart from every checkpoint must change nothing.
                let restore = run.checkpoint().await;
                let epoch = run.epoch;
                run = Run::new(StreamDedupSpec {
                    restore: RestoreFrom::for_tests(&restore),
                    ..spec.clone()
                })
                .await;
                run.epoch = epoch;
            } else {
                run.barrier(BarrierKind::EpochOnly).await;
            }
            prop_assert_eq!(run.entries().await, state.len());
        }
        Ok(())
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn any_input_passes_the_rows_of_the_reference_by_key(epochs in epochs()) {
        check_against_the_reference(0, epochs)?;
    }

    #[test]
    fn any_input_passes_the_rows_of_the_reference_by_key_and_time(epochs in epochs()) {
        check_against_the_reference(1, epochs)?;
    }

    #[test]
    fn any_input_passes_the_rows_of_the_reference_within_the_watermark(epochs in epochs()) {
        check_against_the_reference(2, epochs)?;
    }
}

/// A continuous run drops a key that its watermark has passed. The next epoch's record is older than
/// that watermark, and a row of the key must not count as new there, nor after a restart.
#[tokio::test]
async fn an_evicted_key_stays_late_in_the_next_continuous_epoch_and_after_a_restart() {
    use crate::task::{BarrierStep, FrameStep, Stage, StepInput, WatermarkFrom};
    use krishiv_exec::exchange::stream::{BarrierFrame, InputState, StreamFrame, WatermarkFrame};

    const NONE: StepInput<'static> = StepInput {
        source_positions: &[],
        ended_splits: &[],
        source_gaps: &[],
        source_requests: &[],
        watermarks: &[],
        split_watermarks: &[],
    };
    fn step(backend: &Arc<MemoryBackend>, restore: Option<RestoreFrom>) -> BarrierStep {
        let spec = StreamDedupSpec {
            restore,
            ..keys_spec(backend, true)
        };
        let op = StreamDedup::new(spec).expect("an operator");
        let contexts = Box::new(|_: &EpochContext, _: usize| standalone_task_context());
        BarrierStep::new(
            vec![Stage::Stateful(Arc::new(op))],
            WatermarkFrom::InBand,
            context(None, 0..KEY_GROUPS),
            contexts,
        )
        .expect("a step")
    }
    /// How many rows came out of these frames.
    async fn feed(step: &mut BarrierStep, frames: Vec<StreamFrame>) -> usize {
        let mut rows = 0;
        for frame in frames {
            step.accept(0, frame, &NONE).await.expect("accepted");
            while let Some(out) = step.next_output().await.expect("an output") {
                if let StreamFrame::Data(batch) = out {
                    rows += batch.data().num_rows();
                }
            }
        }
        rows
    }
    let start = |epoch| {
        StreamFrame::EpochStart(Arc::new(EpochContext {
            epoch: EpochId(epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkView::both(0),
        }))
    };
    let barrier = |epoch| {
        StreamFrame::Barrier(BarrierFrame {
            epoch: EpochId(epoch),
            kind: BarrierKind::Checkpoint,
        })
    };
    let row = || StreamFrame::Data(Batch::new(rows(&[(Some("a"), Some(1), "a1")])));
    let passed = StreamFrame::Watermark(WatermarkFrame {
        event_time_us: 5 * SECOND,
        state: InputState::Active,
    });

    let backend = Arc::new(MemoryBackend::new());
    let mut first = step(&backend, None);
    let frames = vec![start(1), row(), passed, barrier(1)];
    assert_eq!(feed(&mut first, frames).await, 1);
    let snapshots = first.take_ack().expect("an ack").state;
    assert_eq!(feed(&mut first, vec![start(2), row()]).await, 0);

    let restore = RestoreFrom::for_tests(&snapshots);
    let mut again = step(&backend, restore).with_watermark(5 * SECOND);
    assert_eq!(feed(&mut again, vec![start(2), row()]).await, 0);
}
