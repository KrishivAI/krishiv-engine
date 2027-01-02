// SPDX-License-Identifier: Apache-2.0
//! The inner join against a nested loop over the rows that were on time, and its state between epochs.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, BooleanArray, Int64Array, StructArray, TimestampMicrosecondArray};
use arrow_schema::{DataType as ArrowType, Field, TimeUnit};
use krishiv_exec::FnPredicate;
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::MemoryBackend;
use krishiv_state::StateSnapshot;
use krishiv_state::key::{slot_end, slot_start};
use krishiv_types::DataType;
use krishiv_types::stream::TaskId;

use super::super::bounds::TimeEnd;
use super::*;
use crate::state_layout::{RestoreFrom, test_layout};
use krishiv_types::stream::QueryId;

mod goldens;
mod key_first;
mod outer;
mod probes;
mod recovery;

const S: i64 = 1_000_000;
const NO_WATERMARK: i64 = i64::MIN;

/// Key, event time in seconds, id.
type Row = (Option<i64>, Option<i64>, i64);

fn row(key: i64, seconds: i64, id: i64) -> Row {
    (Some(key), Some(seconds), id)
}

fn time_type() -> ArrowType {
    ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn times(rows: &[Row]) -> TimestampMicrosecondArray {
    let times = rows.iter().map(|r| r.1.map(|t| t * S));
    TimestampMicrosecondArray::from_iter(times).with_timezone("UTC")
}

fn batch(rows: &[Row]) -> Batch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|r| r.0).collect::<Int64Array>()),
        Arc::new(times(rows)),
        Arc::new(rows.iter().map(|r| Some(r.2)).collect::<Int64Array>()),
    ];
    Batch::new(RecordBatch::try_new(side_schema(time_type()), columns).expect("a batch"))
}

/// As [`batch`], with the time as the ten-second window that ends there; a NULL window has values below it.
fn window_batch(rows: &[Row]) -> Batch {
    let nulls = times(rows).nulls().cloned();
    let ends: TimestampMicrosecondArray = rows
        .iter()
        .map(|r| Some(r.1.map_or(r.2, |t| t * S)))
        .collect();
    let ends = ends.with_timezone("UTC");
    let starts = ends.unary::<_, arrow_array::types::TimestampMicrosecondType>(|t| t - 10 * S);
    let ArrowType::Struct(fields) = window_type() else {
        panic!("a window is a struct");
    };
    let starts = starts.with_timezone("UTC");
    let window = StructArray::new(fields, vec![Arc::new(starts), Arc::new(ends)], nulls);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|r| r.0).collect::<Int64Array>()),
        Arc::new(window),
        Arc::new(rows.iter().map(|r| Some(r.2)).collect::<Int64Array>()),
    ];
    Batch::new(RecordBatch::try_new(side_schema(window_type()), columns).expect("a batch"))
}

fn window_type() -> ArrowType {
    let end = |name: &str| Field::new(name, time_type(), true);
    ArrowType::Struct(vec![end("start"), end("end")].into())
}

fn side_schema(time: ArrowType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Int64, true),
        Field::new("t", time, true),
        Field::new("id", ArrowType::Int64, true),
    ]))
}

fn key(ordinal: usize, data_type: DataType) -> JoinKeyPart {
    JoinKeyPart {
        ordinal,
        field: None,
        data_type,
        null_safe: false,
    }
}

fn side() -> JoinSideSpec {
    JoinSideSpec {
        schema: side_schema(time_type()),
        keys: vec![key(0, DataType::Long)],
        time: Some(SideTime {
            ordinal: 1,
            window: false,
            late: true,
            null: NullTime::Drop,
        }),
        predicate: None,
    }
}

/// `l.k = r.k AND r.t BETWEEN l.t AND l.t + 10 seconds`, with one-second buckets.
fn interval(backend: &Arc<MemoryBackend>) -> SymmetricJoinSpec {
    // A test that changes the bounds may need the places of the expiry too.
    let names = SymmetricJoin::state_names(&[DataType::Long], [Some(0); 2]).expect("the names");
    SymmetricJoinSpec {
        operator: StateOperatorId(3),
        join_type: StreamJoinType::Inner,
        left: side(),
        right: side(),
        bounds: JoinStateBounds {
            left: SideBound::Interval {
                lower: TimeEnd::inclusive(-10 * S),
                upper: TimeEnd::inclusive(0),
            },
            right: SideBound::Interval {
                lower: TimeEnd::inclusive(0),
                upper: TimeEnd::inclusive(10 * S),
            },
        },
        residual: None,
        conditions: None,
        bucket_us: Some(S),
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: test_layout(&names),
        restore: None,
        spill: None,
    }
}

/// `l.k = r.k AND l.t = r.t`, where `t` is a watermarked time or its window.
fn time_key(backend: &Arc<MemoryBackend>, window: bool) -> SymmetricJoinSpec {
    let mut spec = interval(backend);
    for side in [&mut spec.left, &mut spec.right] {
        if window {
            side.schema = side_schema(window_type());
            side.keys.extend([0, 1].map(|field| JoinKeyPart {
                field: Some(field),
                ..key(1, DataType::Timestamp)
            }));
        } else {
            side.keys.push(key(1, DataType::Timestamp));
        }
        side.time.as_mut().expect("a time").window = window;
    }
    spec.bounds = JoinStateBounds {
        left: SideBound::KeyWatermark { ordinal: 1 },
        right: SideBound::KeyWatermark { ordinal: 1 },
    };
    spec
}

fn context(memory: Option<usize>) -> StreamTaskContext {
    let exec = match memory {
        Some(limit) => limited_task_context(limit),
        None => standalone_task_context(),
    };
    StreamTaskContext {
        query: QueryId(1),
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation: 0,
        writer: crate::WriterId([1; 16]),
        conf: Arc::default(),
        key_groups: 0..KEY_GROUPS,
        released: crate::ReleasedThrough::default(),
        exec: exec.expect("a task context"),
    }
}

/// One task of the join.
struct Run {
    op: SymmetricJoin,
    local: LocalState,
    budget: usize,
    epoch: u64,
    /// What the barriers returned, until a test takes it.
    returned: Vec<Batch>,
    /// The keys each side's batches had, for a join that stores its rows by key.
    keys: [BTreeSet<(KeyGroup, Vec<u8>)>; 2],
}

impl Run {
    async fn new(spec: SymmetricJoinSpec) -> Self {
        Self::with_memory(spec, None).await
    }

    async fn with_memory(spec: SymmetricJoinSpec, memory: Option<usize>) -> Self {
        Self::in_context(spec, &context(memory)).await
    }

    async fn in_context(spec: SymmetricJoinSpec, context: &StreamTaskContext) -> Self {
        let op = SymmetricJoin::new(spec).expect("a join");
        let local = op.local_state(context).await.expect("its state");
        Self {
            op,
            local,
            budget: usize::MAX,
            epoch: 0,
            returned: Vec::new(),
            keys: Default::default(),
        }
    }

    async fn emit(&mut self, trigger: EmitTrigger) -> Result<EmitStep> {
        self.op.emit(&trigger, &mut self.local).await
    }

    /// Starts the next epoch, whose watermark is `seconds`.
    async fn begin(&mut self, seconds: i64) {
        self.begin_with(seconds, seconds).await;
    }

    /// Starts the next epoch: rows are late at `late` seconds and evicted at `eviction`.
    async fn begin_with(&mut self, late: i64, eviction: i64) {
        let watermark = WatermarkView {
            for_late_events_us: late.saturating_mul(S),
            for_eviction_us: eviction.saturating_mul(S),
        };
        self.begin_at(0, watermark).await;
    }

    /// Starts the next epoch, whose time is `batch_timestamp_us`.
    async fn begin_at(&mut self, batch_timestamp_us: i64, watermark: WatermarkView) {
        self.epoch += 1;
        let context = EpochContext {
            epoch: EpochId(self.epoch),
            batch_timestamp_us,
            watermark,
        };
        let step = self.emit(EmitTrigger::EpochStart(Arc::new(context))).await;
        assert!(matches!(step, Ok(EmitStep::Done(None))));
    }

    async fn barrier(&mut self, kind: BarrierKind) -> Option<Vec<StateSnapshot>> {
        let frame = BarrierFrame {
            epoch: EpochId(self.epoch),
            kind,
        };
        loop {
            match self.emit(EmitTrigger::Barrier(frame)).await {
                Ok(EmitStep::Done(snapshots)) => return snapshots,
                Ok(EmitStep::Batch(rows)) => self.returned.push(rows),
                Ok(EmitStep::Continue) => {}
                other => panic!("a barrier ended as {:?}", other.map(|_| ())),
            }
        }
    }

    async fn checkpoint(&mut self) -> Vec<StateSnapshot> {
        let snapshots = self.barrier(BarrierKind::Checkpoint).await;
        snapshots.expect("a checkpoint has snapshots")
    }

    /// Notes the keys of a batch, for [`Run::stored`].
    fn note(&mut self, side: JoinSide, batch: &Batch) {
        if !matches!(self.op.layout, Layout::KeyFirst { .. }) {
            return;
        }
        let of = self.op.side(side);
        let rows = of
            .rows(
                batch.data(),
                of.predicate.as_ref(),
                &self.op.encoder,
                i64::MIN,
                true,
            )
            .expect("the batch's rows")
            .rows;
        self.keys[index(side)].extend(rows.into_iter().map(|row| (row.group, row.key)));
    }

    /// The slices of one batch, each the ids of its pairs.
    async fn slices(&mut self, side: JoinSide, batch: &Batch) -> Vec<Vec<(i64, i64)>> {
        let input = side.input();
        self.note(side, batch);
        let mut slices = Vec::new();
        loop {
            let step = self
                .op
                .prefetch(input, batch, self.budget, &mut self.local)
                .await
                .expect("prefetch");
            match self.op.process(input, batch, &mut self.local) {
                Ok(OperatorOutput::NeedMoreInput(out)) => {
                    slices.push(out.map(|b| pairs(&b)).unwrap_or_default());
                }
                other => panic!("process ended as {:?}", other.map(|_| ())),
            }
            if step == PrefetchStep::Ready {
                return slices;
            }
        }
    }

    async fn push(&mut self, side: JoinSide, batch: &Batch) -> Vec<(i64, i64)> {
        let mut pairs = self.slices(side, batch).await.concat();
        pairs.sort_unstable();
        pairs
    }

    /// Late, stored and probed rows of a side's input.
    fn counted(&mut self, side: JoinSide) -> (u64, u64, u64) {
        let counters = self.op.counters(&mut self.local).expect("the join's state");
        let side = counters.sides[index(side)];
        (side.late_rows, side.stored_rows, side.probed_rows)
    }

    fn task(&mut self) -> &mut JoinTask {
        task_of(&mut self.local).expect("the join's state")
    }

    /// How many rows a side holds, those of NULL time included and those of passed buckets not.
    async fn stored(&mut self, side: JoinSide) -> usize {
        if let Layout::KeyFirst { .. } = self.op.layout {
            let task = super::key_first::task_of(&mut self.local).expect("the join's state");
            let keys = self.keys[index(side)].iter();
            let keys = keys.map(|(group, key)| (*group, key.as_slice()));
            return task.rows_of(side, keys).await.expect("the side's rows");
        }
        let JoinTask { handle, sides, .. } = self.task();
        let (handle, state) = (handle.as_ref(), &sides[index(side)]);
        let evicted = |key: &[u8]| {
            let meta = &state.meta[&group_of(key)];
            key < &state.place.expired(group_of(key), meta.evicted_us).1[..]
        };
        let held = scan(handle, state, &state.overlay, false).await;
        let all = scan(handle, state, &state.overlay, true).await;
        let live = |key: &Bytes| held.contains(key) || !evicted(key);
        all.iter().filter(|key| live(key)).count()
    }

    /// How many rows the store holds of a side, evicted ones that wait for a checkpoint included.
    async fn committed(&mut self, side: JoinSide) -> usize {
        let JoinTask { handle, sides, .. } = self.task();
        let state = &sides[index(side)];
        let overlay = Overlay::default();
        scan(handle.as_ref(), state, &overlay, true).await.len()
    }
}

fn group_of(key: &[u8]) -> KeyGroup {
    KeyGroup::new(u32::from_be_bytes([0, 0, key[0], key[1]])).expect("a key group")
}

/// The keys of the rows in `overlay` and, if `committed`, in the side's store, without the matched markers.
async fn scan(
    handle: &dyn StateHandle,
    state: &SideState,
    overlay: &Overlay,
    committed: bool,
) -> Vec<Bytes> {
    let mut keys: Vec<Bytes> = Vec::new();
    for &group in state.meta.keys() {
        // The whole slot, so that the bucket of NULL times is read too.
        let slot = state.place.slot;
        let (from, to) = (slot_start(group, slot), slot_end(group, slot));
        let span = Span {
            from: &from,
            to: &to,
            committed_from: if committed { &from } else { &to },
        };
        let read = overlay.read(handle, LAST_COMMIT, span, usize::MAX);
        for (key, _) in read.await.expect("a scan").entries {
            // A marker is its row's key and one byte more.
            if !keys.last().is_some_and(|row| key.starts_with(row)) {
                keys.push(key);
            }
        }
    }
    keys
}

/// The id of a row that is NULL, or that the join does not return.
const NONE: i64 = -1;

fn pairs(batch: &Batch) -> Vec<(i64, i64)> {
    let ids = |column: usize| match batch.data().columns().get(column) {
        Some(ids) => {
            let ids = ids.as_primitive::<Int64Type>();
            ids.iter().map(|id| id.unwrap_or(NONE)).collect()
        }
        None => vec![NONE; batch.data().num_rows()],
    };
    ids(2).into_iter().zip(ids(5)).collect()
}

fn error<T>(result: Result<T>) -> String {
    match result {
        Ok(_) => panic!("it is refused"),
        Err(error) => error.to_string(),
    }
}

use JoinSide::{Left, Right};

#[tokio::test]
async fn both_arrival_orders_meet_once() {
    let left = batch(&[row(1, 0, 10), row(2, 0, 11), row(1, 5, 12)]);
    // In the interval of 10 only, of 10 and 12, of 12 only, of none, of another key.
    let right = batch(&[
        row(1, 4, 20),
        row(1, 10, 21),
        row(1, 15, 22),
        row(1, 16, 23),
        row(3, 1, 24),
    ]);
    let expected = [(10, 20), (10, 21), (12, 21), (12, 22)];
    for first in [Left, Right] {
        let mut run = Run::new(interval(&Arc::new(MemoryBackend::new()))).await;
        run.begin(NO_WATERMARK).await;
        let (a, b) = if first == Left {
            (&left, &right)
        } else {
            (&right, &left)
        };
        assert_eq!(run.push(first, a).await, []);
        assert_eq!(run.push(first.other(), b).await, expected);
        // The rows of an epoch meet those of later ones, before and after a checkpoint.
        run.barrier(BarrierKind::EpochOnly).await;
        run.begin(NO_WATERMARK).await;
        assert_eq!(run.push(Right, &batch(&[row(2, 1, 25)])).await, [(11, 25)]);
        run.checkpoint().await;
        run.begin(NO_WATERMARK).await;
        assert_eq!(run.push(Right, &batch(&[row(2, 2, 26)])).await, [(11, 26)]);
    }
}

#[tokio::test]
async fn a_small_budget_joins_in_slices() {
    let left: Vec<Row> = (0..7).map(|id| row(1, id, id)).collect();
    let mut run = Run::new(interval(&Arc::new(MemoryBackend::new()))).await;
    run.begin(NO_WATERMARK).await;
    run.push(Left, &batch(&left)).await;
    run.budget = 1;
    let slices = run
        .slices(Right, &batch(&[row(1, 7, 100), row(1, 8, 101)]))
        .await;
    assert!(slices.len() >= 14, "{slices:?}");
    assert!(slices.iter().all(|s| s.len() <= 1), "{slices:?}");
    let mut all = slices.concat();
    all.sort_unstable();
    let expected: Vec<_> = (0..7).flat_map(|l| [(l, 100), (l, 101)]).collect();
    assert_eq!(all, expected);
    assert_eq!(run.stored(Right).await, 2);
    // The slices of one batch count its rows once.
    assert_eq!(run.counted(Right), (0, 2, 14));
}

#[tokio::test]
async fn a_small_budget_walks_empty_buckets_in_slices() {
    let mut run = Run::new(interval(&Arc::new(MemoryBackend::new()))).await;
    run.begin(NO_WATERMARK).await;
    run.budget = 1;
    // The probe range covers several one-second buckets and the other side holds nothing in any of them.
    let slices = run.slices(Right, &batch(&[row(1, 7, 100)])).await;
    assert!(slices.len() > 1, "{slices:?}");
    assert!(slices.iter().all(Vec::is_empty), "{slices:?}");
}

#[tokio::test]
async fn late_null_and_filtered_rows_neither_join_nor_stay() {
    let mut spec = interval(&Arc::new(MemoryBackend::new()));
    spec.right.predicate = Some(Arc::new(FnPredicate(|b: &RecordBatch| {
        let ids = b.column(2).as_primitive::<Int64Type>();
        Ok(BooleanArray::from_unary(ids, |id| id != 23))
    })));
    // The pair (10, 24) fails the condition over both sides.
    spec.residual = Some(Arc::new(FnPredicate(|b: &RecordBatch| {
        let ids = b.column(5).as_primitive::<Int64Type>();
        Ok(BooleanArray::from_unary(ids, |id| id != 24))
    })));
    let mut run = Run::new(spec).await;
    run.begin(5).await;
    run.push(
        Left,
        &batch(&[row(1, 6, 10), row(1, 5, 11), (None, Some(6), 12)]),
    )
    .await;
    assert_eq!(run.stored(Left).await, 1);
    let right = batch(&[
        row(1, 7, 20),
        (Some(1), None, 21),
        (None, Some(7), 22),
        row(1, 7, 23),
        row(1, 7, 24),
    ]);
    assert_eq!(run.push(Right, &right).await, [(10, 20)]);
    // 24 stays: another left row could satisfy the condition.
    assert_eq!(run.stored(Right).await, 2);
    assert_eq!(run.counted(Left), (1, 1, 0));
    // The condition over both sides runs after the probe.
    assert_eq!(run.counted(Right), (0, 2, 2));
}

/// As in Spark, a row that is dropped for its time is never given to the side's own predicate.
#[tokio::test]
async fn a_dropped_row_does_not_reach_the_side_predicate() {
    let mut spec = interval(&Arc::new(MemoryBackend::new()));
    spec.right.predicate = Some(Arc::new(FnPredicate(|b: &RecordBatch| {
        let ids = b.column(2).as_primitive::<Int64Type>();
        // Fails on a late row or one without a time.
        assert!(ids.values().iter().all(|&id| id < 90), "{ids:?}");
        Ok(BooleanArray::from_unary(ids, |id| id != 23))
    })));
    let mut run = Run::new(spec).await;
    run.begin(5).await;
    run.push(Left, &batch(&[row(1, 6, 10)])).await;
    let right = batch(&[
        row(1, 3, 90),
        (Some(1), None, 91),
        row(1, 7, 23),
        row(1, 7, 24),
    ]);
    assert_eq!(run.push(Right, &right).await, [(10, 24)]);
    assert_eq!(run.stored(Right).await, 1);
}

#[tokio::test]
async fn null_safe_keys_meet_and_kept_null_times_stay() {
    let mut spec = interval(&Arc::new(MemoryBackend::new()));
    for side in [&mut spec.left, &mut spec.right] {
        side.keys[0].null_safe = true;
    }
    let mut run = Run::new(spec).await;
    run.begin(NO_WATERMARK).await;
    run.push(Left, &batch(&[(None, Some(1), 10), row(1, 1, 11)]))
        .await;
    assert_eq!(
        run.push(Right, &batch(&[(None, Some(2), 20)])).await,
        [(10, 20)]
    );

    // `<=>` over the watermarked time itself, or its window.
    for window in [false, true] {
        let rows = if window { window_batch } else { batch };
        let mut spec = time_key(&Arc::new(MemoryBackend::new()), window);
        for side in [&mut spec.left, &mut spec.right] {
            side.keys.iter_mut().for_each(|k| k.null_safe = true);
            side.time.as_mut().expect("a time").null = NullTime::Keep;
        }
        let mut run = Run::new(spec).await;
        run.begin(NO_WATERMARK).await;
        run.push(Left, &rows(&[(Some(1), None, 10), row(1, 1, 11)]))
            .await;
        run.checkpoint().await;
        run.begin(1_000).await;
        run.checkpoint().await;
        run.begin(1_000).await;
        // The row of NULL time alone.
        assert_eq!(run.stored(Left).await, 1);
        assert_eq!(
            run.push(Right, &rows(&[(Some(1), None, 20)])).await,
            [(10, 20)]
        );
    }
}

#[tokio::test]
async fn a_watermarked_key_is_evicted_at_the_watermark() {
    for window in [false, true] {
        let rows = if window { window_batch } else { batch };
        let mut run = Run::new(time_key(&Arc::new(MemoryBackend::new()), window)).await;
        run.begin(NO_WATERMARK).await;
        let left = rows(&[
            row(1, 10, 10),
            row(1, 20, 11),
            row(1, 21, 12),
            (Some(1), None, 13),
        ]);
        run.push(Left, &left).await;
        assert_eq!(run.stored(Left).await, 3);
        assert_eq!(run.push(Right, &rows(&[row(1, 20, 20)])).await, [(11, 20)]);
        run.checkpoint().await;
        run.begin(20).await;
        // Late at the watermark, on time above it.
        let right = rows(&[row(1, 20, 21), row(1, 21, 22), (Some(1), None, 23)]);
        assert_eq!(run.push(Right, &right).await, [(12, 22)]);
        run.barrier(BarrierKind::EpochOnly).await;
        // The times 10 and 20 are gone on both sides.
        assert_eq!(run.stored(Left).await, 1);
        assert_eq!(run.stored(Right).await, 1);
    }
}

/// Spark's `shouldRunAnotherBatch`: only a watermark that expires rows is worth an epoch of its own.
#[test]
fn a_watermark_that_expires_rows_gets_an_epoch_without_data() {
    let backend = Arc::new(MemoryBackend::new());
    let asked = |spec| SymmetricJoin::new(spec).unwrap().no_data_epoch();
    assert_eq!(asked(interval(&backend)), NoDataEpoch::OnWatermarkAdvance);
    assert_eq!(
        asked(time_key(&backend, true)),
        NoDataEpoch::OnWatermarkAdvance
    );
}

/// Spark evicts row by row; a bucket wider than the step of the watermark still holds rows that are evicted.
#[tokio::test]
async fn an_old_row_of_a_side_without_a_watermark_finds_no_evicted_row() {
    for (window, checkpoint) in [(false, false), (false, true), (true, false), (true, true)] {
        let rows = if window { window_batch } else { batch };
        let mut spec = time_key(&Arc::new(MemoryBackend::new()), window);
        spec.bucket_us = Some(60 * S);
        spec.right.time.as_mut().expect("a time").late = false;
        let mut run = Run::new(spec).await;
        run.begin(NO_WATERMARK).await;
        let left = rows(&[row(1, 10, 10), row(1, 20, 11), row(1, 21, 12)]);
        run.push(Left, &left).await;
        run.begin(20).await;
        run.barrier(if checkpoint {
            BarrierKind::Checkpoint
        } else {
            BarrierKind::EpochOnly
        })
        .await;
        run.begin(20).await;
        let right = rows(&[row(1, 10, 20), row(1, 20, 21), row(1, 21, 22)]);
        assert_eq!(run.push(Right, &right).await, [(12, 22)]);
        assert_eq!(run.counted(Right).0, 0, "no row of this side is late");
    }
}

#[tokio::test]
async fn every_barrier_evicts_and_a_checkpoint_empties_the_overlay() {
    let mut run = Run::new(interval(&Arc::new(MemoryBackend::new()))).await;
    run.begin(NO_WATERMARK).await;
    run.push(
        Left,
        &batch(&[row(1, 0, 10), row(1, 9, 11), row(1, 10, 12)]),
    )
    .await;
    assert_eq!(
        run.barrier(BarrierKind::EpochOnly).await.map(|s| s.len()),
        None
    );
    assert!(run.task().memory.size() > 0);
    assert_eq!(run.checkpoint().await.len(), 1);
    assert_eq!(run.task().held(), 0);
    assert_eq!(run.task().memory.size(), 0);
    assert_eq!(run.stored(Left).await, 3);

    // At 20 the left rows up to time 10, less a millisecond, are evicted: the row of time 10 itself stays.
    run.begin(20).await;
    run.barrier(BarrierKind::EpochOnly).await;
    let kept = run.stored(Left).await;
    run.begin(20).await;
    run.barrier(BarrierKind::EpochOnly).await;
    assert_eq!((kept, run.stored(Left).await), (1, 1));
    // The store deletes them at the next checkpoint, whose own watermark evicts the last one.
    assert_eq!(run.committed(Left).await, 3);
    run.begin(21).await;
    run.checkpoint().await;
    assert_eq!(run.stored(Left).await, 0);
    assert_eq!(run.committed(Left).await, 0);
    assert!(run.task().sides.iter().all(|side| side.moved.is_empty()));
    let evicted: Vec<i64> = run.task().sides[0]
        .meta
        .values()
        .map(|m| m.evicted_us)
        .collect();
    assert!(evicted.iter().all(|&e| e == 11 * S - 1_000), "{evicted:?}");
}

#[tokio::test]
async fn an_on_time_row_in_an_evicted_bucket_joins_until_the_barrier() {
    // A left row matches times 5 to 15 s before it, so at a watermark of 100 s the left rows below 105 s are evicted.
    let mut spec = interval(&Arc::new(MemoryBackend::new()));
    spec.bounds = JoinStateBounds {
        left: SideBound::Interval {
            lower: TimeEnd::inclusive(5 * S),
            upper: TimeEnd::inclusive(15 * S),
        },
        right: SideBound::Interval {
            lower: TimeEnd::inclusive(-15 * S),
            upper: TimeEnd::inclusive(-5 * S),
        },
    };
    let mut run = Run::new(spec).await;
    run.begin(100).await;
    run.checkpoint().await;
    run.begin(100).await;
    // Both are on time. The one of 103 s matches times up to 98 s, which are late, so it goes at the next barrier.
    assert_eq!(
        run.push(Left, &batch(&[row(1, 103, 10), row(1, 107, 11)]))
            .await,
        []
    );
    assert_eq!(run.stored(Left).await, 2);
    assert_eq!(
        run.push(Right, &batch(&[row(1, 101, 20)])).await,
        [(11, 20)]
    );
    run.checkpoint().await;
    assert_eq!(run.stored(Left).await, 1);
}

#[tokio::test]
async fn a_restored_join_repeats_nothing_and_keeps_its_bucket_width() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(interval(&backend)).await;
    run.begin(NO_WATERMARK).await;
    run.push(Left, &batch(&[row(1, 0, 10), row(1, 3, 11)]))
        .await;
    run.push(Right, &batch(&[row(1, 4, 20)])).await;
    let restore = run.checkpoint().await;
    // After the checkpoint, and lost with the task.
    run.begin(NO_WATERMARK).await;
    run.push(Left, &batch(&[row(1, 4, 12)])).await;

    let mut spec = interval(&backend);
    spec.bucket_us = Some(7 * S);
    spec.restore = RestoreFrom::for_tests(&restore);
    let mut again = Run::new(spec).await;
    again.epoch = 1;
    again.begin(NO_WATERMARK).await;
    assert_eq!(again.stored(Left).await, 2);
    assert_eq!(again.push(Left, &batch(&[row(1, 4, 12)])).await, [(12, 20)]);
    let right = batch(&[row(1, 5, 21)]);
    assert_eq!(
        again.push(Right, &right).await,
        [(10, 21), (11, 21), (12, 21)]
    );
    let mut widths = again.task().sides.iter().flat_map(|s| s.meta.values());
    assert!(widths.all(|m| m.buckets == Buckets::Width(S)));
}

#[tokio::test]
async fn a_full_pool_leaves_the_batch_to_be_processed_again() {
    let mut run = Run::with_memory(interval(&Arc::new(MemoryBackend::new())), Some(1)).await;
    run.begin(NO_WATERMARK).await;
    let left = batch(&[row(1, 0, 10)]);
    let op = &run.op;
    let step = op.prefetch(0, &left, usize::MAX, &mut run.local).await;
    assert_eq!(step.expect("prefetch"), PrefetchStep::Ready);
    for _ in 0..2 {
        let out = op.process(0, &left, &mut run.local).expect("process");
        assert!(matches!(out, OperatorOutput::NeedMemory { bytes } if bytes > 0));
    }
    assert_eq!(run.stored(Left).await, 0);
    assert_eq!(run.counted(Left), (0, 0, 0));
    assert!(run.task().cursor.is_some());
}

#[tokio::test]
async fn a_join_refuses_a_wrong_driver() {
    let mut run = Run::new(interval(&Arc::new(MemoryBackend::new()))).await;
    let rows = batch(&[row(1, 0, 10)]);
    let early = run.op.prefetch(0, &rows, 1, &mut run.local).await;
    assert!(error(early).contains("before an epoch began"));
    run.begin(NO_WATERMARK).await;
    let input = run.op.prefetch(2, &rows, 1, &mut run.local).await;
    assert!(error(input).contains("no input 2"));
    assert!(error(run.op.process(0, &rows, &mut run.local)).contains("not prefetched"));
    run.op
        .prefetch(0, &rows, 1, &mut run.local)
        .await
        .expect("prefetch");
    let other = run.op.prefetch(1, &rows, 1, &mut run.local).await;
    assert!(error(other).contains("changed between slices"));

    let mut run = Run::new(interval(&Arc::new(MemoryBackend::new()))).await;
    run.begin(NO_WATERMARK).await;
    run.op
        .prefetch(0, &rows, 1, &mut run.local)
        .await
        .expect("prefetch");
    assert!(error(run.op.process(1, &rows, &mut run.local)).contains("changed between slices"));
    let barrier = |epoch| {
        EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(epoch),
            kind: BarrierKind::EpochOnly,
        })
    };
    assert!(error(run.emit(barrier(1)).await).contains("inside a batch"));
    let rest = run.op.prefetch(0, &rows, usize::MAX, &mut run.local).await;
    assert!(matches!(rest, Ok(PrefetchStep::Ready)));
    run.op.process(0, &rows, &mut run.local).expect("process");
    assert!(error(run.emit(barrier(2)).await).contains("barrier of epoch 2"));
    let mut foreign: LocalState = Box::new(());
    assert!(error(run.op.process(0, &rows, &mut foreign)).contains("another operator's"));
}

#[test]
fn a_join_that_cannot_run_is_refused() {
    let backend = Arc::new(MemoryBackend::new());
    let refusal = |change: &dyn Fn(&mut SymmetricJoinSpec)| {
        let mut spec = interval(&backend);
        change(&mut spec);
        error(SymmetricJoin::new(spec))
    };
    assert!(
        refusal(&|s| s.left.keys[0].data_type = DataType::Timestamp).contains("differ in type")
    );
    assert!(
        refusal(&|s| s.bounds.left = SideBound::KeyWatermark { ordinal: 0 })
            .contains("a watermarked key on one side only")
    );
    assert!(refusal(&|s| s.bucket_us = Some(0)).contains("a join bucket of 0 us"));
    assert!(
        refusal(&|s| {
            s.left.keys.clear();
            s.right.keys.clear();
        })
        .contains("needs an equality")
    );
    assert!(refusal(&|s| s.right.keys[0].ordinal = 9).contains("column 9 of 3"));
}

/// Random rows over many epochs, with budgets, barriers and restarts mixed in, give the pairs a nested loop finds
/// among the rows that were on time.
#[tokio::test]
async fn the_join_is_the_nested_loop_over_the_on_time_rows() {
    for seed in 1..=12_u64 {
        let mut state = seed;
        let mut next = |below: i64| {
            // SplitMix64.
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            i64::try_from((z ^ (z >> 31)) >> 1).expect("63 bits") % below
        };
        let backend = Arc::new(MemoryBackend::new());
        let mut run = Run::new(interval(&backend)).await;
        let (mut on_time, mut got) = ([Vec::new(), Vec::new()], Vec::new());
        let (mut clock, mut watermark, mut id) = (0, NO_WATERMARK, 0);
        for epoch in 0..25 {
            run.begin(watermark).await;
            run.budget = usize::try_from(1 + next(600)).expect("small");
            for _ in 0..next(4) {
                let side = if next(2) == 0 { Left } else { Right };
                let rows: Vec<Row> = (0..next(8))
                    .map(|_| {
                        id += 1;
                        row(next(3), clock - 12 + next(16), id)
                    })
                    .collect();
                let kept = rows.iter().filter(|r| r.1 > Some(watermark));
                on_time[index(side)].extend(kept.copied());
                got.extend(run.push(side, &batch(&rows)).await);
            }
            if next(3) == 0 {
                let restore = run.checkpoint().await;
                if next(2) == 0 {
                    let mut spec = interval(&backend);
                    spec.restore = RestoreFrom::for_tests(&restore);
                    let epoch = run.epoch;
                    run = Run::new(spec).await;
                    run.epoch = epoch;
                }
            } else {
                run.barrier(BarrierKind::EpochOnly).await;
            }
            clock += next(6);
            if epoch > 2 {
                watermark = watermark.max(clock - 8);
            }
        }
        let mut expected = Vec::new();
        for l in &on_time[0] {
            for r in &on_time[1] {
                let apart = r.1.expect("a time") - l.1.expect("a time");
                if l.0 == r.0 && (0..=10).contains(&apart) {
                    expected.push((l.2, r.2));
                }
            }
        }
        expected.sort_unstable();
        got.sort_unstable();
        assert!(!expected.is_empty());
        assert_eq!(got, expected, "seed {seed}");
    }
}

/// Only a watermark that moved makes the join write in an epoch without rows: its `meta` record.
#[tokio::test]
async fn an_epoch_without_rows_or_watermark_movement_writes_nothing() {
    let mut run = Run::new(interval(&Arc::default())).await;
    run.begin(1).await;
    run.push(Left, &batch(&[row(1, 5, 10)])).await;
    let first = run.checkpoint().await;
    for _ in 0..3 {
        run.begin(1).await;
        assert_eq!(run.checkpoint().await, first);
    }
    run.begin(2).await;
    let moved = run.checkpoint().await;
    assert_eq!(moved[0].epoch, EpochId(5));
    run.begin(2).await;
    assert_eq!(run.checkpoint().await, moved);
}
