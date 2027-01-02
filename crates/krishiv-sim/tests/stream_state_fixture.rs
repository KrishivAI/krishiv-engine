// SPDX-License-Identifier: Apache-2.0
//! Release N reads the checkpoints of release N-1 (ADR 0026): `tests/fixtures/stream-state/<version>/` holds a whole
//! checkpoint root of a small query, and `rows.txt` what is in its state and what the query returns. Every build opens
//! each of them through the real start, compares the state, runs on and restores again.
//!
//! The query is a left outer interval join of two streams under a `GROUP BY`, in four tasks. Its checkpoint has several
//! epochs, idle ones among them, and one restart.
//!
//! Until a release freezes it, the newest fixture is `current`, and this build has to write the same state. A change of
//! any byte of the state fails here; when it is meant, write the fixture again:
//! `cargo nextest run -p krishiv-sim --test stream_state_fixture --run-ignored only`.
#![expect(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::panic,
    reason = "test code"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::{Path as DirPath, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{Array as _, BooleanArray, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef, TimeUnit};
use futures::StreamExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::aggregate::{
    AggregateExpr, AggregateFunction, AggregateOutput, AggregateSpec, MomentRules,
};
use krishiv_exec::exchange::stream::{BarrierFrame, stream_targets};
use krishiv_exec::physical::{
    HashScheme, OperatorId, PhysNode, RangeNode, StreamJoinBound, StreamJoinColumn, StreamJoinEnd,
    StreamJoinKey, StreamJoinPredicates, StreamJoinRange, StreamJoinSide, StreamJoinTime,
    StreamJoinType, StreamSymmetricJoinPlan,
};
use krishiv_exec::testing::standalone_task_context;
use krishiv_exec::{FnPredicate, LocalState, OperatorOutput};
use krishiv_kernels::hash::routing::key_group_range;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_plan::AttrId;
use krishiv_state::key::{slot_end, slot_start};
use krishiv_state::{
    InstanceBudget, KeyGroup, KeyRef, SlateDbBackend, SlateDbOptions, StateBackend,
    StateOperatorId, StateSnapshot, StateStore,
};
use krishiv_stream::aggregate::{StreamAggregate, StreamAggregateOutput, StreamAggregateSpec};
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::coordinator::cut::NoDataRule;
use krishiv_stream::coordinator::io::{
    BatchSinkHook, CheckpointWriter, CoordinatorEvent, CoordinatorIo, Offsets,
};
use krishiv_stream::coordinator::run::{EpochBatchedLoop, EpochOutcome, LoopConfig, Resume};
use krishiv_stream::coordinator::store::CheckpointStore as _;
use krishiv_stream::coordinator::sweep::{SweepOutcome, Sweeper};
use krishiv_stream::coordinator::watermark::{MultipleWatermarkPolicy, TaskAck, WatermarkTracker};
use krishiv_stream::generation::{OnCorruptCheckpoint, VerifyDepth};
use krishiv_stream::join::lower::{JoinState, join_spec, join_state_names};
use krishiv_stream::join::symmetric::SymmetricJoin;
use krishiv_stream::manifest::ENGINE_VERSION;
use krishiv_stream::metadata::CheckpointMetadata;
use krishiv_stream::plan_check::{
    LINEAGE_VERSION, Matching, OnDefinitionChange, OperatorDescriptor, OperatorKind, StoredOperator,
};
use krishiv_stream::record::decode_record;
use krishiv_stream::recovery::{
    FallBackFacts, OpenState, QueryState, SinkLedger, StartConfig, Started, StatePlan, StateStart,
    WriterClaim, manifest_offsets, start,
};
use krishiv_stream::source_ids::PlanSources;
use krishiv_stream::state_layout::{OperatorLayout, RestoreFrom};
use krishiv_stream::task::SourceControl;
use krishiv_stream::{
    BarrierAck, CheckpointLog, EmitStep, EmitTrigger, EventTimeStats, Manifest, PrefetchStep,
    ReadLimit, ReadUnit, ReleasedThrough, StreamStateOp, StreamTaskContext, WriterId,
};
use krishiv_types::DataType;
use krishiv_types::StructField;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{
    EpochContext, EpochId, QueryId, SourceId, SourceOffset, SourceSplit, SplitId, TaskId,
    WatermarkId,
};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path;

/// The folder of the checkpoint root in a fixture; the state's files name each other by it.
const ROOT: &str = "checkpoint";
const ROWS: &str = "rows.txt";
const QUERY: QueryId = QueryId(0xf1c5);
const PARTITIONS: u32 = 4;
const AGGREGATE: StateOperatorId = StateOperatorId(0);
const JOIN: StateOperatorId = StateOperatorId(1);
/// The coordinator's one task: it hosts every partition.
const TASK: TaskId = TaskId {
    fragment: 0,
    partition: 0,
};
/// One second, in microseconds.
const S: i64 = 1_000_000;
const START: i64 = 1_700_000_000 * S;
const DELAY_MS: i64 = 10_000;
/// The last epoch before the restart, of the checkpoint, and of the run after it.
const FIRST_RUN: u64 = 4;
const FIXTURE: u64 = 7;
const NEXT: u64 = 8;
const LAST: u64 = 9;

/// A row of the source: its side of the join (0 left, 1 right), key, event time and id.
#[derive(Debug, Clone, Copy)]
struct Row {
    side: u32,
    key: Option<i64>,
    time: Option<i64>,
    id: i64,
}

/// The rows of an epoch. Epoch 2 moves the watermark without rows and epoch 3 does nothing, as do 6 and 7; the rows of
/// epoch 8 match left rows of the checkpoint.
fn rows(epoch: u64) -> Vec<Row> {
    let after = match epoch {
        0 => 0,
        1 => 10,
        4 => 40,
        5 => 50,
        8 => 55,
        _ => return Vec::new(),
    };
    let epoch = i64::try_from(epoch).unwrap();
    let row = |i: i64| Row {
        side: u32::from(i % 2 == 1),
        key: (i % 11 != 10).then_some((i / 2 + epoch) % 12),
        // A left row without an event time stays in the state for ever.
        time: (i != 22).then_some(START + (after + i * 7 % 10) * S),
        id: epoch * 100 + i,
    };
    (0..24).map(row).collect()
}

fn input_schema() -> SchemaRef {
    let time = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Int64, true),
        Field::new("t", time, true),
        Field::new("id", ArrowType::Int64, true),
    ]))
}

fn batch(rows: &[Row]) -> Batch {
    let keys: Int64Array = rows.iter().map(|r| r.key).collect();
    let times: TimestampMicrosecondArray = rows.iter().map(|r| r.time).collect();
    let ids: Int64Array = rows.iter().map(|r| Some(r.id)).collect();
    let columns = vec![
        Arc::new(keys) as _,
        Arc::new(times.with_timezone("UTC")) as _,
        Arc::new(ids) as _,
    ];
    Batch::new(RecordBatch::try_new(input_schema(), columns).unwrap())
}

/// The rows of one side for each partition, as the exchange deals them.
fn deal(rows: &[Row], side: u32) -> Vec<Vec<Row>> {
    let rows: Vec<Row> = rows.iter().copied().filter(|r| r.side == side).collect();
    let mut targets = Vec::new();
    let scheme = HashScheme::KeyGroupV1;
    stream_targets(&batch(&rows), &[0], scheme, PARTITIONS, &mut targets).unwrap();
    let mut dealt = vec![Vec::new(); usize::try_from(PARTITIONS).unwrap()];
    for (row, target) in rows.iter().zip(targets) {
        dealt[usize::try_from(target).unwrap()].push(*row);
    }
    dealt
}

/// `l LEFT JOIN r ON l.k = r.k AND r.t >= l.t AND r.t < l.t + INTERVAL 10 SECONDS`.
fn join_plan() -> StreamSymmetricJoinPlan {
    let [left, right] = [true, false].map(|keep_null| StreamJoinSide {
        input: Box::new(PhysNode::Range(RangeNode {
            start: 0,
            end: 1,
            step: 1,
            num_slices: None,
            output: AttrId(0),
        })),
        time: Some(StreamJoinTime {
            column: 1,
            window: false,
            late: true,
            keep_null,
        }),
        predicate: None,
    });
    let key = StreamJoinColumn {
        column: 0,
        field: None,
    };
    let end = |offset_us, strict| Some(StreamJoinEnd { offset_us, strict });
    StreamSymmetricJoinPlan {
        operator_id: OperatorId(7),
        join_type: StreamJoinType::LeftOuter,
        left,
        right,
        keys: vec![StreamJoinKey {
            left: key,
            right: key,
            data_type: DataType::Long,
            null_safe: false,
        }],
        bound: StreamJoinBound::Time {
            left: StreamJoinRange {
                lower: end(-10 * S, true),
                upper: end(0, false),
            },
            right: StreamJoinRange {
                lower: end(0, false),
                upper: end(10 * S, true),
            },
        },
        residual: None,
    }
}

fn join_predicates() -> StreamJoinPredicates {
    let in_interval = |pairs: &RecordBatch| {
        let [left, right] =
            [1, 4].map(|c| pairs.column(c).as_primitive::<TimestampMicrosecondType>());
        let keep = left.iter().zip(right);
        let keep = keep.map(|(l, r)| Some((l?..l? + 10 * S).contains(&r?)));
        Ok(keep.collect::<BooleanArray>())
    };
    StreamJoinPredicates {
        left: None,
        right: None,
        residual: Some(Arc::new(FnPredicate(in_interval))),
    }
}

/// The names of each operator's states, in plan order.
fn state_names() -> [Vec<String>; 2] {
    let aggregate = StreamAggregate::state_name(&[DataType::Long], None).unwrap();
    [
        vec![aggregate],
        join_state_names(&join_plan()).unwrap().to_vec(),
    ]
}

/// The plan's stateful operators, in plan order.
fn operators() -> Vec<OperatorDescriptor> {
    let kinds = [
        OperatorKind::StateStoreSave,
        OperatorKind::SymmetricHashJoin,
    ];
    let of = |((kind, names), lineage): ((_, Vec<String>), u64)| {
        let field = |name: &str| vec![StructField::new(name, DataType::Long, true)];
        let mut of = OperatorDescriptor::new(kind, field("k"), field("v")).with_lineage(lineage);
        let schemas = of.states.remove(OperatorDescriptor::DEFAULT_STATE).unwrap();
        let states = names.into_iter().map(|name| (name, schemas.clone()));
        of.states = states.collect();
        of
    };
    kinds
        .into_iter()
        .zip(state_names())
        .zip(1..)
        .map(of)
        .collect()
}

/// One operator of one partition.
struct Op {
    op: Box<dyn StreamStateOp>,
    local: LocalState,
}

impl Op {
    async fn open(op: Box<dyn StreamStateOp>, generation: u32, partition: u32) -> Self {
        let context = StreamTaskContext {
            query: QUERY,
            task: TaskId {
                fragment: 0,
                partition,
            },
            generation,
            conf: Arc::default(),
            key_groups: key_group_range(partition, PARTITIONS),
            exec: standalone_task_context().unwrap(),
            writer: WriterId([1; 16]),
            released: ReleasedThrough::default(),
        };
        let local = op.local_state(&context).await.unwrap();
        Self { op, local }
    }

    async fn push(&mut self, input: u32, batch: &Batch) -> Vec<Batch> {
        let mut output = Vec::new();
        loop {
            let step = self.op.prefetch(input, batch, usize::MAX, &mut self.local);
            let step = step.await.unwrap();
            match self.op.process(input, batch, &mut self.local).unwrap() {
                OperatorOutput::NeedMoreInput(batch) => output.extend(batch),
                other => panic!("the operator returned {other:?}"),
            }
            if step == PrefetchStep::Ready {
                return output;
            }
        }
    }

    async fn emit(&mut self, trigger: &EmitTrigger) -> (Vec<Batch>, Vec<StateSnapshot>) {
        let mut output = Vec::new();
        loop {
            match self.op.emit(trigger, &mut self.local).await.unwrap() {
                EmitStep::Done(snapshots) => return (output, snapshots.unwrap_or_default()),
                EmitStep::Batch(batch) => output.push(batch),
                EmitStep::Continue => {}
                EmitStep::NeedMemory { .. } => panic!("the pool has no limit"),
            }
        }
    }
}

/// One partition: the join and the aggregate over its output.
struct Partition {
    join: Op,
    aggregate: Op,
}

impl Partition {
    async fn open(
        partition: u32,
        generation: u32,
        backend: &Arc<dyn StateBackend>,
        layouts: &[OperatorLayout],
        restore: Option<&RestoreFrom>,
    ) -> Self {
        let [aggregate, join] = layouts else {
            panic!("the plan has two operators");
        };
        let state = JoinState {
            backend: Arc::clone(backend),
            layout: join.clone(),
            restore: restore.cloned(),
        };
        let mut plan = join_plan();
        plan.operator_id = OperatorId(JOIN.0);
        let conf = BTreeMap::new();
        let spec = join_spec(
            &plan,
            input_schema(),
            input_schema(),
            join_predicates(),
            &conf,
            state,
        );
        let mut spec = spec.unwrap();
        spec.operator = JOIN;
        let join = SymmetricJoin::new(spec).unwrap();
        let spec = StreamAggregateSpec {
            operator: AGGREGATE,
            aggregate: AggregateSpec {
                input: join.schema(),
                group_by: vec![0],
                aggregates: vec![
                    AggregateExpr::count_star("c"),
                    AggregateExpr::new(AggregateFunction::Sum, 5, ArrowType::Int64, "s"),
                ],
                output: AggregateOutput::Final,
                ansi: false,
                spill: None,
                require_unit_weights: false,
                moments: MomentRules::default(),
                unsorted_map_keys_from: usize::MAX,
                udafs: None,
            },
            key_types: vec![DataType::Long],
            time: None,
            output: StreamAggregateOutput::Update,
            backend: Arc::clone(backend),
            layout: aggregate.clone(),
            restore: restore.cloned(),
        };
        let aggregate = StreamAggregate::new(spec).unwrap();
        Self {
            join: Op::open(Box::new(join), generation, partition).await,
            aggregate: Op::open(Box::new(aggregate), generation, partition).await,
        }
    }

    /// Runs an epoch over the rows of each side: the rows of the aggregate, and the snapshots of both operators.
    async fn epoch(
        &mut self,
        start: &EmitTrigger,
        sides: [Vec<Row>; 2],
        barrier: &EmitTrigger,
    ) -> (Vec<Batch>, Vec<StateSnapshot>) {
        self.join.emit(start).await;
        self.aggregate.emit(start).await;
        for (rows, side) in sides.iter().zip(0..) {
            if !rows.is_empty() {
                for joined in self.join.push(side, &batch(rows)).await {
                    self.aggregate.push(0, &joined).await;
                }
            }
        }
        let (joined, mut snapshots) = self.join.emit(barrier).await;
        for joined in joined {
            self.aggregate.push(0, &joined).await;
        }
        let (output, of_aggregate) = self.aggregate.emit(barrier).await;
        snapshots.extend(of_aggregate);
        (output, snapshots)
    }
}

/// What one process saw.
#[derive(Default)]
struct Report {
    /// The checkpoint it started from.
    restored: Option<Manifest>,
    /// The state it started from, a line per entry.
    state: Vec<String>,
    /// What the query returned, a line per row.
    output: Vec<String>,
}

fn tracker() -> WatermarkTracker {
    let delays = BTreeMap::from([(WatermarkId(0), DELAY_MS)]);
    WatermarkTracker::epoch_batched(MultipleWatermarkPolicy::Min, delays)
}

struct Io {
    generation: u32,
    state: QueryState,
    ledger: SinkLedger,
    layouts: Vec<OperatorLayout>,
    next_state_slot: u32,
    partitions: tokio::sync::Mutex<Vec<Partition>>,
    output: Mutex<Vec<String>>,
    /// As the loop's own tracker, for the manifests: it and the newest value of the watermark.
    watermark: Mutex<(WatermarkTracker, BTreeMap<WatermarkId, i64>)>,
    acks: tokio::sync::mpsc::UnboundedSender<BarrierAck>,
    inbox: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<BarrierAck>>,
}

/// The source's position counts epochs.
fn offset(epochs: u64) -> SourceOffset {
    SourceOffset::new(1, &epochs.to_be_bytes())
}

fn epochs_of(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}

impl Io {
    async fn epoch(&self, start: Arc<EpochContext>, barrier: BarrierFrame) -> BarrierAck {
        let epoch = start.epoch;
        let rows = rows(epoch.0);
        let [left, right] = [0, 1].map(|side| deal(&rows, side));
        let start = EmitTrigger::EpochStart(start);
        let barrier = EmitTrigger::Barrier(barrier);
        let (mut lines, mut state) = (Vec::new(), Vec::new());
        let mut partitions = self.partitions.lock().await;
        for (partition, sides) in partitions.iter_mut().zip(left.into_iter().zip(right)) {
            let (output, snapshots) = partition.epoch(&start, sides.into(), &barrier).await;
            state.extend(snapshots);
            for batch in output {
                for row in 0..batch.num_rows() {
                    let mut line = format!("output {}", epoch.0);
                    for column in batch.data().columns() {
                        let column = column.as_primitive::<Int64Type>();
                        match column.is_valid(row) {
                            true => write!(line, " {}", column.value(row)).unwrap(),
                            false => line.push_str(" NULL"),
                        }
                    }
                    lines.push(line);
                }
            }
        }
        lines.sort();
        self.output.lock().unwrap().extend(lines);
        let mut times = EventTimeStats::EMPTY;
        rows.iter()
            .filter_map(|r| r.time)
            .for_each(|t| times.add(t));
        let count = u64::try_from(rows.len()).unwrap();
        BarrierAck {
            epoch,
            generation: self.generation,
            task: TASK,
            source_positions: Vec::new(),
            event_time: vec![(WatermarkId(0), times)],
            watermarks: Vec::new(),
            split_watermarks: Vec::new(),
            state,
            prepared: Vec::new(),
            late_rows: Vec::new(),
            ended_splits: Vec::new(),
            new_splits: Vec::new(),
            rows_in: count,
            rows_out: count,
            key_load: Vec::new(),
            future_rows: Vec::new(),
            bad_records: 0,
            source_gaps: Vec::new(),
        }
    }
}

impl CoordinatorIo for Io {
    fn send(&self, _task: TaskId, msg: SourceControl) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            let SourceControl::StartEpoch {
                context,
                units,
                kind,
            } = msg
            else {
                return Ok(());
            };
            let epoch = context.epoch;
            let mut ack = self.epoch(context, BarrierFrame { epoch, kind }).await;
            let positions = units.into_iter().map(|(split, unit)| {
                let from = epochs_of(&unit.descriptor);
                assert_eq!(from, epoch.0, "the source reads one step an epoch");
                (split, unit, offset(from + 1))
            });
            ack.source_positions = positions.collect();
            {
                let (tracker, newest) = &mut *self.watermark.lock().unwrap();
                tracker.observe(&[TaskAck {
                    ack: &ack,
                    ended: false,
                }])?;
                newest.extend(tracker.per_id_us());
            }
            self.acks.send(ack).unwrap();
            Ok(())
        })
    }

    fn next_event(&self) -> BoxFuture<'_, CoordinatorEvent> {
        Box::pin(async move {
            let ack = self.inbox.lock().await.recv().await.unwrap();
            CoordinatorEvent::Ack(ack)
        })
    }

    fn initial_offset<'a>(
        &'a self,
        _split: &'a SourceSplit,
        _at_start: bool,
    ) -> BoxFuture<'a, Result<SourceOffset, KrishivError>> {
        Box::pin(async { Ok(offset(0)) })
    }

    /// One step more, so that every epoch runs, with rows or without.
    fn latest_offset<'a>(
        &'a self,
        _source: SourceId,
        start: &'a Offsets,
        _limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        let next = |(split, from): (&SourceSplit, &SourceOffset)| {
            (split.clone(), offset(epochs_of(&from.bytes) + 1))
        };
        Box::pin(async move { Ok(start.iter().map(next).collect()) })
    }

    fn splits(&self, source: SourceId) -> BoxFuture<'_, Result<Vec<SourceSplit>, KrishivError>> {
        let split = SplitId::new("s0");
        Box::pin(async move { Ok(vec![SourceSplit { source, split }]) })
    }

    fn source_committed<'a>(
        &'a self,
        _source: SourceId,
        _epoch: EpochId,
        _offsets: &'a Offsets,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }

    fn committed_is_destructive(&self, _source: SourceId) -> bool {
        false
    }

    fn read_units<'a>(
        &'a self,
        split: &'a SourceSplit,
        from: &'a SourceOffset,
        _to: Option<&'a SourceOffset>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>, KrishivError>> {
        Box::pin(async move {
            Ok(vec![ReadUnit {
                split: split.split.clone(),
                index: 0,
                version: 1,
                descriptor: from.bytes.to_vec().into(),
            }])
        })
    }

    fn combine_positions(
        &self,
        _split: &SourceSplit,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, KrishivError> {
        Ok(units[0].1.clone())
    }

    fn batch_sink(&self) -> Option<&dyn BatchSinkHook> {
        None
    }

    fn writer(&self) -> &dyn CheckpointWriter {
        self
    }

    fn sleep(&self, time: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(time))
    }
}

impl CheckpointWriter for Io {
    fn manifest(
        &self,
        epoch: EpochId,
        acks: &[&BarrierAck],
        _ended: &BTreeSet<SourceSplit>,
    ) -> Result<Manifest, KrishivError> {
        let [ack] = acks else {
            panic!("one task acks an epoch");
        };
        let mut state: BTreeMap<_, Vec<StateSnapshot>> = BTreeMap::new();
        for snapshot in &ack.state {
            let of = state.entry(snapshot.namespace.operator).or_default();
            of.push(snapshot.clone());
        }
        let stored = operators().into_iter().zip(&self.layouts).zip(0..);
        let stored = stored.map(|((descriptor, layout), ordinal)| {
            let stored = StoredOperator {
                ordinal,
                lineage_version: LINEAGE_VERSION,
                descriptor,
                places: layout.states.clone(),
                ttl: None,
            };
            (StateOperatorId(ordinal), stored)
        });
        let positions = ack.source_positions.iter();
        Ok(Manifest {
            query_id: QUERY,
            generation: self.generation,
            epoch,
            source_offsets: positions
                .map(|(split, _, end)| (split.clone(), end.clone()))
                .collect(),
            state,
            watermarks: self.watermark.lock().unwrap().1.clone(),
            split_watermarks: BTreeMap::new(),
            ended_splits: BTreeMap::new(),
            key_group_hash: 1,
            key_groups: 4096,
            key_group_ranges: PARTITIONS,
            cleaned_through: BTreeMap::new(),
            staged_cleanup_floor: self.ledger.staged_cleanup_floor(),
            sinks: self.ledger.manifest_sinks(epoch, acks)?,
            operators: stored.collect(),
            next_operator_id: 2,
            next_state_slot: self.next_state_slot,
            engine_version: ENGINE_VERSION.to_owned(),
            plan_features: BTreeSet::new(),
            source_identities: BTreeMap::new(),
            high_water: BTreeMap::new(),
            late_rows: BTreeMap::new(),
            future_rows: BTreeMap::new(),
            bad_records: 0,
            source_loss: BTreeMap::new(),
            data_time_us: None,
            kept_from: None,
        })
    }

    fn seal(
        &self,
        epoch: EpochId,
        snapshots: Vec<StateSnapshot>,
    ) -> BoxFuture<'_, Result<Vec<StateSnapshot>, KrishivError>> {
        Box::pin(self.state.seal(epoch, snapshots))
    }

    fn commit(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(self.ledger.commit(epoch))
    }
}

fn start_config(state: &QueryState) -> StartConfig {
    StartConfig {
        // A checkpoint this build cannot read has to fail the test, not to fall back to an older one.
        on_corrupt_checkpoint: OnCorruptCheckpoint::Fail,
        verify_state: VerifyDepth::Full,
        max_failed_starts: 100,
        max_ancestors: 64,
        destructive_hold_back: false,
        state_format_version: 1,
        state_backends: state.names(),
        key_group_hash: 1,
        key_groups: 4096,
        plan_features: krishiv_plan_codec::ReaderFeatures::all(),
        sources: PlanSources::Unnamed(1),
        started_at_ms: 1_765_000_000_000,
        claim: WriterClaim::default(),
    }
}

/// What the loop resumes from.
async fn resume(
    log: &CheckpointLog,
    root: &CheckpointRoot,
    started: &Started,
    committed: Option<EpochId>,
) -> Resume {
    let durable = started.restored.as_ref().map(|m| m.epoch);
    let mut records = Vec::new();
    for &epoch in durable.iter().chain(&started.replay.chain) {
        let bytes = root.read(&format!("epochs/{}.json", epoch.0)).await;
        let bytes = bytes.unwrap().unwrap();
        records.push(decode_record(epoch, &bytes).unwrap().body);
    }
    let manifests = match durable {
        Some(through) => manifest_offsets(log, through).await.unwrap(),
        None => BTreeMap::new(),
    };
    Resume {
        records,
        durable,
        committed,
        manifests,
        b_max: None,
        first_new: Some(started.replay.first_new),
        starts: started.replay.start_offsets.clone(),
        ..Resume::default()
    }
}

/// The slots of the plan's states, as the start assigns them, and the next free one.
fn layouts(restored: Option<&Manifest>) -> (Vec<OperatorLayout>, u32) {
    let mut next = restored.map_or(0, |manifest| manifest.next_state_slot);
    let none = BTreeMap::new();
    let mut layouts = Vec::new();
    for (names, id) in state_names().iter().zip([AGGREGATE, JOIN]) {
        let stored = restored.map_or(&none, |manifest| &manifest.operators[&id].places);
        let names = names.iter().map(String::as_str);
        layouts.push(OperatorLayout::assign(names, stored, &mut next).unwrap());
    }
    (layouts, next)
}

/// Every entry of the opened state. Entries that differ only in their key group share a line, with the ranges of their
/// groups: the join stores a record in every group.
async fn dump(open: OpenState, at: EpochId) -> Vec<String> {
    let hex = |bytes: &[u8]| {
        bytes.iter().fold(String::new(), |mut hex, b| {
            write!(hex, "{b:02x}").unwrap();
            hex
        })
    };
    let mut entries: BTreeMap<_, Vec<(u32, u32)>> = BTreeMap::new();
    for (operator, handles) in open.handles {
        let layout = &open.layouts[usize::try_from(operator.0).unwrap()];
        for (partition, handle) in (0..PARTITIONS).zip(handles) {
            for (name, place) in &layout.states {
                for group in key_group_range(partition, PARTITIONS) {
                    let of = KeyGroup::new(group).unwrap();
                    let (from, to) = (slot_start(of, place.slot), slot_end(of, place.slot));
                    let mut found = handle.scan_range(KeyRef(&from), KeyRef(&to), at);
                    while let Some(entry) = found.next().await {
                        let (key, value) = entry.unwrap();
                        let (of, key) = key.split_at(2);
                        assert_eq!(u32::from(u16::from_be_bytes(of.try_into().unwrap())), group);
                        let entry = (operator.0, name.clone(), hex(key), hex(&value));
                        let groups = entries.entry(entry).or_default();
                        match groups.last_mut() {
                            Some((_, last)) if *last + 1 == group => *last = group,
                            _ => groups.push((group, group)),
                        }
                    }
                }
            }
            handle.close().await;
        }
    }
    let line = |((operator, name, key, value), groups): ((u32, String, String, String), Vec<_>)| {
        let groups: Vec<String> = groups.iter().map(|(a, b)| format!("{a}-{b}")).collect();
        let groups = groups.join(",");
        format!("state {operator} {name} {groups} {key} {value}")
    };
    entries.into_iter().map(line).collect()
}

/// Starts the query in `dir`, runs it until epoch `until` is committed, and sweeps the state. The
/// report has the state it started from only when `compare` is set: reading it opens every instance once more.
async fn run(dir: &DirPath, process: u8, until: u64, compare: bool) -> Report {
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(dir).unwrap());
    let writer = WriterId([process; 16]);
    let root = CheckpointRoot::new(Arc::clone(&store), Path::from(ROOT));
    let log = CheckpointLog::new(root.clone(), writer);
    let options = SlateDbOptions {
        block_cache_bytes: 1 << 20,
        max_unflushed_bytes: 8 << 20,
        // So that the checkpoint of the fixture has a deleted range that is not finished.
        range_deletes_per_commit: 1,
    };
    let state = QueryState::slatedb(SlateDbBackend::new(
        StateStore::for_tests(store),
        Path::from(ROOT),
        &options,
    ));
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(8 << 30),
        ..MemoryConfig::default()
    });
    let plan = StatePlan {
        query: QUERY,
        operators: operators(),
        matching: Matching::Ordinal,
        schema_check: true,
        on_definition_change: OnDefinitionChange::Spark,
        partitions: PARTITIONS,
        fall_back: FallBackFacts::default(),
        sources: Vec::new(),
    };
    let checks = StateStart::new(state.clone(), plan, InstanceBudget::new(1024), pool, None);
    let metadata = CheckpointMetadata {
        query_id: QUERY,
        created_at_ms: 1_765_000_000_000,
    };
    let metadata = log.open_metadata(metadata).await.unwrap();
    assert_eq!(metadata.query_id, QUERY);
    let started = start(&log, &start_config(&state), &checks).await.unwrap();
    let generation = started.generation;
    let restored = started.restored.clone();
    let mut report = Report::default();

    let (layouts, next_state_slot) = layouts(restored.as_ref());
    if let (true, Some(manifest)) = (compare, &restored) {
        let open = checks.open(&started).await.unwrap();
        assert_eq!(open.layouts, layouts);
        assert_eq!(open.next_state_slot, next_state_slot);
        report.state = dump(open, manifest.epoch).await;
    }

    let backend = state.backend().unwrap();
    let restore = restored.as_ref().map(|manifest| RestoreFrom {
        epoch: manifest.epoch,
        snapshots: manifest.state.values().flatten().cloned().collect(),
    });
    let mut partitions = Vec::new();
    for partition in 0..PARTITIONS {
        let opened = Partition::open(partition, generation, &backend, &layouts, restore.as_ref());
        partitions.push(opened.await);
    }

    let ledger = SinkLedger::open(&log, &started, QUERY, BTreeMap::new(), Some(1));
    let ledger = ledger.await.unwrap();
    let resume = resume(&log, &root, &started, ledger.committed()).await;
    let mut trackers = [tracker(), tracker()];
    let watermarks = restored.as_ref().map(|m| m.watermarks.clone());
    let watermarks = watermarks.unwrap_or_default();
    if let Some(record) = resume.records.last() {
        let newest = watermarks.get(&WatermarkId(0));
        let newest = newest.map_or(i64::MIN, |us| us / 1_000);
        for tracker in &mut trackers {
            tracker.restore(record.context.watermark, newest);
        }
    }
    let [of_loop, of_manifests] = trackers;
    let (acks, inbox) = tokio::sync::mpsc::unbounded_channel();
    let io = Io {
        generation,
        state,
        ledger,
        layouts,
        next_state_slot,
        partitions: tokio::sync::Mutex::new(partitions),
        output: Mutex::default(),
        watermark: Mutex::new((of_manifests, watermarks)),
        acks,
        inbox: tokio::sync::Mutex::new(inbox),
    };
    let config = LoopConfig {
        generation,
        start_slot: started.start_slot,
        start_header: started.start_header.clone(),
        writer,
        sources: started.sources.clone(),
        tasks: vec![TASK],
        task_sources: BTreeMap::new(),
        aligned_tasks: Vec::new(),
        limit: ReadLimit::All,
        conf: BTreeMap::new(),
        commit_every: 1,
        close_timeout: Duration::from_secs(10),
        commit_retry: Duration::from_secs(60),
        previous: None,
        cancel_grace_period: Duration::from_secs(30),
        released: ReleasedThrough::default(),
        destructive_hold_back: false,
    };
    let no_data = NoDataRule::new(true, false);
    let mut epochs = EpochBatchedLoop::new(&io, &root, config, of_loop, no_data, EpochId::FIRST)
        .resume(resume)
        .unwrap();
    let mut now = 1_000_000 * i64::from(generation);
    loop {
        now += 1;
        match epochs.run_epoch(now, &[]).await.unwrap() {
            EpochOutcome::Ran(epoch) if epoch.0 == until => break,
            EpochOutcome::Ran(_) => {}
            other => panic!("the source always has a step: {other:?}"),
        }
    }
    let position = epochs.log_position();
    drop(epochs);
    let sweeper = Sweeper::new(Arc::new(root), backend, generation, position);
    match sweeper.sweep().await {
        SweepOutcome::Swept(_) => {}
        other => panic!("the sweep gave {other:?}"),
    }
    report.restored = restored;
    report.output = io.output.into_inner().unwrap();
    report
}

/// [`run`] in a runtime of its own, which ends with everything the process started.
fn process(dir: &DirPath, process: u8, until: u64, compare: bool) -> Report {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(run(dir, process, until, compare))
}

/// Writes the checkpoint of the fixture into `dir`; what its epochs returned.
fn write_checkpoint(dir: &DirPath) -> Vec<String> {
    let mut output = process(dir, 1, FIRST_RUN, false).output;
    output.extend(process(dir, 2, FIXTURE, false).output);
    output
}

/// Runs on from the checkpoint in `dir`, with a restart: the state of the checkpoint, and what the new epochs returned.
fn run_on(dir: &DirPath) -> (Vec<String>, Vec<String>) {
    let next = process(dir, 3, NEXT, true);
    let restored = next.restored.unwrap();
    assert_eq!(restored.epoch, EpochId(FIXTURE));
    let snapshots: Vec<_> = restored.state.values().flatten().collect();
    assert_eq!(snapshots.len(), 8, "two operators in four ranges");
    assert!(
        snapshots.iter().any(|s| s.epoch < restored.epoch),
        "the last epoch of the fixture is idle in some ranges: {snapshots:?}"
    );
    // The handle bytes end with the pending ranges: without one, with a count of 0.
    assert!(
        snapshots.iter().any(|s| !s.handle.ends_with(&[0; 4])),
        "a deleted range of the fixture is not finished: {snapshots:?}"
    );
    let last = process(dir, 4, LAST, true);
    assert_eq!(last.restored.unwrap().epoch, EpochId(NEXT));
    assert_ne!(last.state, next.state, "epoch {NEXT} changed the state");
    (next.state, [next.output, last.output].concat())
}

fn fixtures() -> PathBuf {
    let root = DirPath::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    root.join("tests/fixtures/stream-state")
}

fn copy(from: &DirPath, to: &DirPath) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &to);
        } else {
            fs::copy(entry.path(), to).unwrap();
        }
    }
}

/// Fails at the first line that differs: the whole lists are long.
fn assert_lines(what: &str, found: &[String], expected: &[String]) {
    for (n, (found, expected)) in found.iter().zip(expected).enumerate() {
        assert_eq!(found, expected, "{what}: line {n}");
    }
    assert_eq!(found.len(), expected.len(), "{what}: lines");
}

fn committed_rows(fixture: &DirPath) -> (Vec<String>, Vec<String>) {
    let rows = fs::read_to_string(fixture.join(ROWS)).unwrap();
    let rows = rows.lines().map(str::to_owned);
    rows.partition(|line| line.starts_with("state "))
}

#[test]
fn every_committed_checkpoint_restores_and_runs_on() {
    let mut versions = 0;
    for fixture in fs::read_dir(fixtures()).unwrap() {
        let fixture = fixture.unwrap().path();
        let version = fixture.display();
        let (state, output) = committed_rows(&fixture);
        assert!(!state.is_empty() && !output.is_empty(), "{version}: {ROWS}");
        let new = [NEXT, LAST].map(|epoch| format!("output {epoch} "));
        let expected: Vec<String> = output
            .into_iter()
            .filter(|line| new.iter().any(|epoch| line.starts_with(epoch)))
            .collect();
        for epoch in &new {
            let returned = expected.iter().any(|line| line.starts_with(epoch));
            assert!(returned, "{version}: no row for {epoch}");
        }

        let dir = tempfile::tempdir().unwrap();
        copy(&fixture.join(ROOT), &dir.path().join(ROOT));
        let (found, returned) = run_on(dir.path());
        assert_lines(&format!("{version}, state"), &found, &state);
        assert_lines(&format!("{version}, output"), &returned, &expected);
        versions += 1;
    }
    assert!(versions > 0, "no fixture");
}

#[test]
fn this_build_writes_the_state_of_the_current_fixture() {
    let (state, output) = committed_rows(&fixtures().join("current"));
    let dir = tempfile::tempdir().unwrap();
    let mut returned = write_checkpoint(dir.path());
    let (found, next) = run_on(dir.path());
    returned.extend(next);
    let hint = "the bytes of the state changed (the module's comment says what to do)";
    assert_lines(hint, &found, &state);
    assert_lines("output", &returned, &output);
}

#[test]
#[ignore = "writes the fixture"]
fn write_the_current_fixture() {
    let dir = tempfile::tempdir().unwrap();
    let mut output = write_checkpoint(dir.path());
    let written = tempfile::tempdir().unwrap();
    copy(dir.path(), written.path());
    let (state, next) = run_on(dir.path());
    output.extend(next);
    let current = fixtures().join("current");
    if current.exists() {
        fs::remove_dir_all(&current).unwrap();
    }
    copy(&written.path().join(ROOT), &current.join(ROOT));
    let rows = [state, output].concat().join("\n") + "\n";
    fs::write(current.join(ROWS), rows).unwrap();
}
