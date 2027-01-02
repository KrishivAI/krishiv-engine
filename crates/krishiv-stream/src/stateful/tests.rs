// SPDX-License-Identifier: Apache-2.0
//! The stateful operator with a processor written in Rust in place of the user's Python code.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use futures::StreamExt as _;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::rows::norm_key::NormKeyEncoder;
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_plan::analyzer::OutputMode;
use krishiv_state::{
    KeyGroup, MemoryBackend, StateBackend, StateOperatorId, StateSlot, StateSnapshot,
};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, NoDataEpoch, QueryId, TaskId, WatermarkView};

use super::group_state::GroupStateChange;
use super::initial::InitialRows;
use super::layout::{
    Expiry, GroupStateValue, Layout, NO_TIMEOUT, TAG_LIST, TAG_VALUE, TimeIndex, decode_value,
    encode_value, internal, prefix_end, timer_ms,
};
use super::operator::{StatefulOperator, StatefulOperatorSpec, next_due_ms, state_definitions};
use super::server::{KeyedStateServer, StatePage, VariableDefinition, VariableId, VariableKind};
use super::{
    Call, CallStep, ExpiredKey, GroupStateTimeout, KeyRows, ProcessorCaller, ProcessorKind,
    ProcessorSpec, StateKey, TimeMode,
};
use crate::checkpoint_file::WriterId;
use crate::context::StreamTaskContext;
use crate::operator::{EmitStep, EmitTrigger, StreamStateOp};
use crate::state_layout::{OperatorLayout, RestoreFrom};

mod expiry;
mod golden;

const LATE_FREE: i64 = i64::MIN;

/// The layout of an operator with one `LONG` key.
fn layout() -> OperatorLayout {
    let name = StatefulOperator::state_name(&[DataType::Long]).unwrap();
    OperatorLayout::assign([name.as_str()], &BTreeMap::new(), &mut 6).unwrap()
}

fn int(name: &str) -> Field {
    Field::new(name, ArrowType::Int64, true)
}

fn input_schema() -> SchemaRef {
    let time = ArrowType::Timestamp(TimeUnit::Microsecond, None);
    Arc::new(Schema::new(vec![
        int("k"),
        int("v"),
        Field::new("ts", time, true),
    ]))
}

fn initial_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![int("k"), int("v")]))
}

fn output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        int("k"),
        Field::new("what", ArrowType::Utf8, true),
        int("n"),
    ]))
}

/// Rows `(key, value, event time in microseconds)`.
fn rows(rows: &[(i64, i64, Option<i64>)]) -> Batch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|row| Some(row.0)).collect::<Int64Array>()),
        Arc::new(rows.iter().map(|row| Some(row.1)).collect::<Int64Array>()),
        Arc::new(
            rows.iter()
                .map(|row| row.2)
                .collect::<TimestampMicrosecondArray>(),
        ),
    ];
    Batch::new(RecordBatch::try_new(input_schema(), columns).unwrap())
}

fn initial(rows: &[(i64, i64)]) -> Batch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|row| Some(row.0)).collect::<Int64Array>()),
        Arc::new(rows.iter().map(|row| Some(row.1)).collect::<Int64Array>()),
    ];
    Batch::new(RecordBatch::try_new(initial_schema(), columns).unwrap())
}

type Row = (i64, String, i64);

fn row(key: i64, what: &str, n: i64) -> Row {
    (key, what.to_owned(), n)
}

/// What the scripted processor does besides counting.
#[derive(Debug, Clone, Copy, Default)]
struct Script {
    /// Registers a timer (or a group timeout) at every value, in milliseconds.
    timers: bool,
    /// A timer registers the one this many milliseconds later.
    again_ms: Option<i64>,
    /// A call of a group that has state changes nothing (group state only).
    keeps: bool,
}

/// Counts the rows of each key in the state and reports every call.
struct Counter {
    script: Script,
    spec: Option<ProcessorSpec>,
    count: Option<VariableId>,
    call: Option<Call>,
    /// Steps left before one fails half-way; the failing step has written its state.
    steps_left: Arc<AtomicUsize>,
}

fn number(bytes: Option<&Bytes>) -> i64 {
    bytes.map_or(0, |bytes| {
        i64::from_be_bytes(bytes.as_ref().try_into().unwrap())
    })
}

impl Counter {
    fn key_values(&self, keys: &[&StateKey]) -> Vec<i64> {
        let columns = self
            .spec
            .as_ref()
            .unwrap()
            .key_columns(keys.iter().copied())
            .unwrap();
        columns[0].as_primitive::<Int64Type>().values().to_vec()
    }

    fn values(rows: &KeyRows) -> Vec<i64> {
        let chunks = rows.chunks.iter();
        chunks
            .flat_map(|chunk| {
                chunk
                    .column(1)
                    .as_primitive::<Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    async fn data(&self, state: &mut KeyedStateServer, rows: &KeyRows) -> Result<Vec<Row>> {
        let keys = self.key_values(&rows.keys.iter().map(|span| &span.key).collect::<Vec<_>>());
        let values = Self::values(rows);
        let mut out = Vec::new();
        for (at, span) in rows.keys.iter().enumerate() {
            state.set_key(at)?;
            let values = &values[span.rows.clone()];
            let added = i64::try_from(values.len()).unwrap();
            let count = if let Some(id) = self.count {
                let count = number(state.value(id).await?.as_ref()) + added;
                state.set_value(id, &count.to_be_bytes()).await?;
                if self.script.timers {
                    for ms in values {
                        state.register_timer(*ms).await?;
                    }
                }
                count
            } else {
                let old = state.group_state().await?;
                if self.script.keeps && old.is_some() {
                    state
                        .set_group_state(GroupStateChange::Unchanged, None)
                        .await?;
                    out.push(row(keys[at], "kept", number(old.as_ref())));
                    continue;
                }
                let count = number(old.as_ref()) + added;
                let timeout = values.iter().max().copied().filter(|_| self.script.timers);
                let value = Bytes::copy_from_slice(&count.to_be_bytes());
                state
                    .set_group_state(GroupStateChange::Set(value), timeout)
                    .await?;
                count
            };
            out.push(row(keys[at], "data", count));
        }
        Ok(out)
    }

    async fn expired(
        &self,
        state: &mut KeyedStateServer,
        expired: &[ExpiredKey],
    ) -> Result<Vec<Row>> {
        let keys = self.key_values(&expired.iter().map(|one| &one.key).collect::<Vec<_>>());
        let mut out = Vec::new();
        for (at, one) in expired.iter().enumerate() {
            state.set_key(at)?;
            if self.count.is_some() {
                if let Some(again) = self.script.again_ms {
                    state.register_timer(one.expiry_ms + again).await?;
                }
                out.push(row(keys[at], "timer", one.expiry_ms));
            } else {
                let count = number(state.group_state().await?.as_ref());
                let (change, timeout) = if self.script.keeps {
                    (GroupStateChange::Unchanged, None)
                } else if let Some(again) = self.script.again_ms {
                    let value = Bytes::copy_from_slice(&count.to_be_bytes());
                    (GroupStateChange::Set(value), Some(one.expiry_ms + again))
                } else {
                    (GroupStateChange::Removed, None)
                };
                state.set_group_state(change, timeout).await?;
                out.push(row(keys[at], "timeout", count));
            }
        }
        Ok(out)
    }
}

impl ProcessorCaller for Counter {
    fn open<'a>(
        &'a mut self,
        spec: &'a ProcessorSpec,
        state: &'a mut KeyedStateServer,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.spec = Some(spec.clone());
            if matches!(spec.kind, ProcessorKind::TransformWithState(_)) {
                self.count = Some(state.define(variable("count", VariableKind::Value))?);
            }
            Ok(())
        })
    }

    fn start(&mut self, call: Call) -> Result<()> {
        assert!(
            self.call.is_none(),
            "a call started before the end of the last"
        );
        self.call = Some(call);
        Ok(())
    }

    fn step<'a>(&'a mut self, state: &'a mut KeyedStateServer) -> BoxFuture<'a, Result<CallStep>> {
        Box::pin(async move {
            let Some(call) = self.call.take() else {
                return Ok(CallStep::Done);
            };
            let out = match &call {
                Call::InitialState(rows) => {
                    let values = Self::values(rows);
                    for (at, span) in rows.keys.iter().enumerate() {
                        state.set_key(at)?;
                        let value = values[span.rows.start].to_be_bytes();
                        if let Some(id) = self.count {
                            state.set_value(id, &value).await?;
                        }
                    }
                    Vec::new()
                }
                Call::Data(rows) => self.data(state, rows).await?,
                Call::Timers(expired) | Call::TimedOut(expired) => {
                    self.expired(state, expired).await?
                }
                Call::Complete => return Ok(CallStep::Done),
            };
            let left = self.steps_left.load(Ordering::SeqCst);
            if left == 0 {
                return Err(internal("the user's code failed"));
            }
            self.steps_left.store(left - 1, Ordering::SeqCst);
            let columns: Vec<ArrayRef> = vec![
                Arc::new(out.iter().map(|row| Some(row.0)).collect::<Int64Array>()),
                Arc::new(out.iter().map(|row| Some(&row.1)).collect::<StringArray>()),
                Arc::new(out.iter().map(|row| Some(row.2)).collect::<Int64Array>()),
            ];
            let out = RecordBatch::try_new(output_schema(), columns).unwrap();
            Ok(CallStep::Output(out))
        })
    }
}

fn variable(name: &str, kind: VariableKind) -> VariableDefinition {
    let schema: SchemaRef = Arc::new(Schema::new(vec![int("value")]));
    VariableDefinition {
        name: name.to_owned(),
        kind,
        key_schema: (kind == VariableKind::Map).then(|| Arc::clone(&schema)),
        value_schema: schema,
        ttl_ms: None,
    }
}

fn context(key_groups: std::ops::Range<u32>) -> StreamTaskContext {
    StreamTaskContext {
        query: QueryId(7),
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation: 0,
        writer: WriterId([3; 16]),
        conf: Arc::new(BTreeMap::new()),
        key_groups,
        released: crate::ReleasedThrough::default(),
        exec: krishiv_exec::testing::standalone_task_context().unwrap(),
    }
}

/// Initial rows `(key, value)`, a batch each, that count how often they are read.
#[derive(Debug, Default)]
struct InitialTable {
    rows: Vec<(i64, i64)>,
    reads: AtomicUsize,
}

impl InitialRows for InitialTable {
    fn read<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
    ) -> BoxFuture<'a, Result<BoxStream<'static, Result<RecordBatch>>>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let batches: Vec<_> = (self.rows.iter())
            .map(|row| Ok(initial(&[*row]).into_parts().0))
            .collect();
        Box::pin(async move { Ok(futures::stream::iter(batches).boxed()) })
    }
}

/// A query of one or more tasks over one backend.
struct Query {
    backend: Arc<dyn StateBackend>,
    kind: ProcessorKind,
    script: Script,
    steps_left: Arc<AtomicUsize>,
    with_initial: bool,
    initial_table: Option<Arc<InitialTable>>,
    max_rows: usize,
}

impl Query {
    fn new(kind: ProcessorKind, script: Script) -> Self {
        Self {
            backend: Arc::new(MemoryBackend::new()),
            kind,
            script,
            steps_left: Arc::new(AtomicUsize::new(usize::MAX)),
            with_initial: false,
            initial_table: None,
            max_rows: 2,
        }
    }

    async fn task(&self, groups: std::ops::Range<u32>, restore: &[StateSnapshot]) -> TaskRun {
        let (script, steps_left) = (self.script, Arc::clone(&self.steps_left));
        let callers = move || {
            Ok(Box::new(Counter {
                script,
                spec: None,
                count: None,
                call: None,
                steps_left: Arc::clone(&steps_left),
            }) as Box<dyn ProcessorCaller>)
        };
        let operator = StatefulOperator::new(StatefulOperatorSpec {
            operator: StateOperatorId(3),
            layout: layout(),
            processor: ProcessorSpec {
                kind: self.kind,
                event_time_ttl: false,
                output_mode: OutputMode::Update,
                key_fields: vec![int("k")].into(),
                input_schema: input_schema(),
                output_schema: output_schema(),
                initial_state_schema: self.with_initial.then(initial_schema),
            },
            key_ordinals: vec![0],
            key_types: vec![DataType::Long],
            initial_state_key_ordinals: if self.with_initial { vec![0] } else { vec![] },
            event_time: Some(2),
            backend: Arc::clone(&self.backend),
            restore: RestoreFrom::for_tests(restore),
            callers: Arc::new(callers),
            max_rows_per_call: self.max_rows,
        })
        .unwrap();
        let operator = match &self.initial_table {
            Some(table) => {
                let rows: Arc<dyn InitialRows> = Arc::<InitialTable>::clone(table);
                operator.with_initial_rows(rows).unwrap()
            }
            None => operator,
        };
        let local = operator.local_state(&context(groups)).await.unwrap();
        TaskRun { operator, local }
    }

    async fn whole(&self, restore: &[StateSnapshot]) -> TaskRun {
        self.task(0..KEY_GROUPS, restore).await
    }
}

fn epoch_start(epoch: u64, times: Times) -> EmitTrigger {
    EmitTrigger::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(epoch),
        batch_timestamp_us: times.batch,
        watermark: WatermarkView {
            for_late_events_us: times.late,
            for_eviction_us: times.eviction,
        },
    }))
}

struct TaskRun {
    operator: StatefulOperator,
    local: LocalState,
}

/// The time of an epoch: its batch timestamp and its two watermarks, in microseconds.
#[derive(Debug, Clone, Copy)]
struct Times {
    batch: i64,
    late: i64,
    eviction: i64,
}

fn at_ms(ms: i64) -> Times {
    Times {
        batch: ms * 1000,
        late: LATE_FREE,
        eviction: 0,
    }
}

fn watermark_ms(ms: i64) -> Times {
    Times {
        batch: 0,
        late: LATE_FREE,
        eviction: ms * 1000,
    }
}

impl TaskRun {
    /// A task whose user's code has run `init`, which the start of its first epoch does.
    async fn opened(operator: StatefulOperator, groups: std::ops::Range<u32>) -> Result<Self> {
        let local = operator.local_state(&context(groups)).await?;
        let mut task = Self { operator, local };
        let start = epoch_start(0, at_ms(0));
        task.operator.emit(&start, &mut task.local).await?;
        Ok(task)
    }

    async fn start(&mut self, epoch: u64, times: Times) {
        let start = epoch_start(epoch, times);
        let step = self.operator.emit(&start, &mut self.local).await.unwrap();
        assert!(matches!(step, EmitStep::Done(None)));
    }

    fn feed(&mut self, port: u32, batch: &Batch) {
        let out = self.operator.process(port, batch, &mut self.local).unwrap();
        assert!(matches!(out, OperatorOutput::NeedMoreInput(None)));
    }

    /// Ends the epoch: its rows, sorted, and its snapshots.
    async fn end(
        &mut self,
        epoch: u64,
        kind: BarrierKind,
    ) -> Result<(Vec<Row>, Vec<StateSnapshot>)> {
        let (mut out, snapshots) = self.end_in_order(epoch, kind).await?;
        out.sort();
        Ok((out, snapshots))
    }

    /// Ends the epoch: its rows in the order they came, and its snapshots.
    async fn end_in_order(
        &mut self,
        epoch: u64,
        kind: BarrierKind,
    ) -> Result<(Vec<Row>, Vec<StateSnapshot>)> {
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(epoch),
            kind,
        });
        let mut out = Vec::new();
        loop {
            match self.operator.emit(&barrier, &mut self.local).await? {
                EmitStep::Batch(batch) => {
                    let data = batch.data();
                    let (keys, what) = (data.column(0), data.column(1).as_string::<i32>());
                    let (keys, n) = (
                        keys.as_primitive::<Int64Type>(),
                        data.column(2).as_primitive::<Int64Type>(),
                    );
                    for at in 0..data.num_rows() {
                        out.push(row(keys.value(at), what.value(at), n.value(at)));
                    }
                }
                EmitStep::Continue => {}
                EmitStep::Done(snapshots) => {
                    assert_eq!(snapshots.is_some(), kind == BarrierKind::Checkpoint);
                    return Ok((out, snapshots.unwrap_or_default()));
                }
                other => panic!("unexpected step {other:?}"),
            }
        }
    }

    /// Runs a whole epoch that ends with a checkpoint.
    async fn epoch(
        &mut self,
        epoch: u64,
        times: Times,
        data: &[(i64, i64, Option<i64>)],
    ) -> (Vec<Row>, Vec<StateSnapshot>) {
        self.start(epoch, times).await;
        if !data.is_empty() {
            self.feed(0, &rows(data));
        }
        self.end(epoch, BarrierKind::Checkpoint).await.unwrap()
    }
}

const PROCESSING: ProcessorKind = ProcessorKind::TransformWithState(TimeMode::ProcessingTime);
const TIMERS: Script = Script {
    timers: true,
    again_ms: None,
    keeps: false,
};

// ---- T1: the layout ----

fn state_key(group: u32, user: &'static [u8]) -> StateKey {
    StateKey {
        group: KeyGroup::new(group).unwrap(),
        user: Bytes::from_static(user),
        row: Bytes::from_static(b"row"),
    }
}

const LAYOUT: Layout = Layout {
    operator: StateOperatorId(3),
    slot: StateSlot(6),
};

#[test]
fn time_index_is_in_time_order_and_splits_back() {
    let key = state_key(5, b"user");
    for index in [TimeIndex::Timers(1), TimeIndex::Timeouts] {
        let times = [i64::MIN, -1, 0, 1, 255, 256, i64::MAX];
        let entries: Vec<Bytes> = times
            .iter()
            .map(|ms| LAYOUT.time_entry(index, key.group, *ms, &key.user).unwrap())
            .collect();
        assert!(entries.is_sorted());
        let prefix = LAYOUT.time_prefix(index, key.group).unwrap();
        let end = prefix_end(&prefix).unwrap();
        for (ms, entry) in times.iter().zip(&entries) {
            assert_eq!(index.split(entry).unwrap(), (*ms, key.user.clone()));
            assert!(prefix <= *entry && *entry < end);
            assert!(LAYOUT.time_start(index, key.group, *ms).unwrap() <= *entry);
        }
    }
}

#[test]
fn timers_of_a_key_are_one_range_in_the_order_spark_lists_them() {
    let key = state_key(5, b"user");
    let prefix = LAYOUT.timers_of_key(&key, 1).unwrap();
    // The orders of the goldens `tws-timer-calls` and `tws-timer-registered-while-firing`.
    for listed in [
        &[20_000, 30_000, 9_000_000, 100_000, -7][..],
        &[90_000, 3_000, 2_000, 1_000],
    ] {
        let mut keys: Vec<_> = (listed.iter())
            .map(|ms| LAYOUT.timer_by_key(&key, 1, *ms).unwrap())
            .collect();
        assert!(keys.iter().all(|k| k.starts_with(&prefix)));
        keys.sort();
        let times: Vec<_> = keys.iter().map(|k| timer_ms(k).unwrap()).collect();
        assert_eq!(times, listed);
    }
    assert!(timer_ms(b"short").is_err());
}

#[test]
fn variables_do_not_share_a_prefix() {
    let key = state_key(5, b"b");
    let of = |tag, name| LAYOUT.variable(tag, name, &key, &[]).unwrap();
    let prefix = LAYOUT.variable_prefix(TAG_VALUE, "a", key.group).unwrap();
    assert!(of(TAG_VALUE, "a").starts_with(&prefix));
    assert!(!of(TAG_VALUE, "ab").starts_with(&prefix));
    assert!(!of(TAG_LIST, "a").starts_with(&prefix));
    assert!(
        LAYOUT
            .variable_prefix(TAG_VALUE, &"x".repeat(65_536), key.group)
            .is_err()
    );
}

#[test]
fn values_and_group_states_read_back_and_damage_is_refused() {
    for value in [&b""[..], b"\0abc"] {
        for expiry in [
            None,
            Some(Expiry::At(i64::MIN)),
            Some(Expiry::At(7)),
            Some(Expiry::Pending(7)),
        ] {
            let stored = encode_value(value, expiry);
            let read = (Bytes::copy_from_slice(value), expiry);
            assert_eq!(decode_value(&stored).unwrap(), read);
        }
    }
    assert!(decode_value(&Bytes::new()).is_err());
    assert!(decode_value(&Bytes::from_static(&[9, 1])).is_err());
    assert!(decode_value(&Bytes::from_static(&[1, 1])).is_err());
    assert!(decode_value(&Bytes::from_static(&[4, 1])).is_err());
    // The stored bytes: an expiry time, and a time to live that has not begun.
    let at = encode_value(b"v", Some(Expiry::At(7)));
    assert_eq!(at, b"\x01\0\0\0\0\0\0\0\x07v"[..]);
    let pending = encode_value(b"v", Some(Expiry::Pending(7)));
    assert_eq!(pending, b"\x04\0\0\0\0\0\0\0\x07v"[..]);
    for value in [None, Some(Bytes::new()), Some(Bytes::from_static(b"v"))] {
        for timeout_ms in [NO_TIMEOUT, 0, 77] {
            let state = GroupStateValue {
                value: value.clone(),
                timeout_ms,
            };
            let stored = state.encode();
            assert_eq!(GroupStateValue::decode(&stored).unwrap(), state);
            assert!(GroupStateValue::decode(&stored.slice(..9)).is_err());
        }
    }
    assert!(GroupStateValue::decode(&Bytes::from_static(&[0; 10])).is_err());
}

// ---- T2: time limits ----

#[tokio::test]
async fn a_processing_time_timer_fires_at_its_time() {
    let query = Query::new(PROCESSING, TIMERS);
    let mut task = query.whole(&[]).await;
    let (out, _) = task.epoch(0, at_ms(8), &[(1, 10, None)]).await;
    assert_eq!(out, [row(1, "data", 1)]);
    assert_eq!(next_due_ms(&mut task.local).unwrap(), Some(10));
    assert!(task.epoch(1, at_ms(9), &[]).await.0.is_empty());
    assert_eq!(task.epoch(2, at_ms(10), &[]).await.0, [row(1, "timer", 10)]);
    assert!(task.epoch(3, at_ms(11), &[]).await.0.is_empty());
    assert_eq!(next_due_ms(&mut task.local).unwrap(), None);
}

/// The keys lie in many key groups; Spark fires the timers of a partition in time order, whatever the key.
#[tokio::test]
async fn timers_of_many_key_groups_fire_in_time_order() {
    let mut task = Query::new(PROCESSING, TIMERS).whole(&[]).await;
    let data: Vec<(i64, i64, Option<i64>)> = (0..200_i64)
        .map(|key| (key, 10 + key * 37 % 200, None))
        .collect();
    task.epoch(0, at_ms(1), &data).await;
    task.start(1, at_ms(109)).await;
    let first = task.end_in_order(1, BarrierKind::Checkpoint).await;
    task.start(2, at_ms(1_000)).await;
    let second = task.end_in_order(2, BarrierKind::Checkpoint).await;
    let mut expected: Vec<Row> = data
        .iter()
        .map(|(key, ms, _)| row(*key, "timer", *ms))
        .collect();
    expected.sort_by_key(|(_, _, ms)| *ms);
    assert_eq!(first.unwrap().0, expected[..100]);
    assert_eq!(second.unwrap().0, expected[100..]);
    assert_eq!(next_due_ms(&mut task.local).unwrap(), None);
}

#[tokio::test]
async fn an_event_time_timer_fires_when_the_watermark_reaches_it() {
    let kind = ProcessorKind::TransformWithState(TimeMode::EventTime);
    let mut task = Query::new(kind, TIMERS).whole(&[]).await;
    task.epoch(0, watermark_ms(0), &[(1, 10, None)]).await;
    assert!(task.epoch(1, watermark_ms(9), &[]).await.0.is_empty());
    assert_eq!(
        task.epoch(2, watermark_ms(10), &[]).await.0,
        [row(1, "timer", 10)]
    );
}

#[tokio::test]
async fn a_group_times_out_only_after_its_time() {
    for mode in [
        GroupStateTimeout::ProcessingTime,
        GroupStateTimeout::EventTime,
    ] {
        let times = |ms| match mode {
            GroupStateTimeout::EventTime => watermark_ms(ms),
            _ => at_ms(ms),
        };
        let mut task = Query::new(ProcessorKind::GroupState(mode), TIMERS)
            .whole(&[])
            .await;
        let (out, _) = task
            .epoch(0, times(1), &[(1, 10, None), (1, 3, None)])
            .await;
        assert_eq!(out, [row(1, "data", 2)]);
        assert!(task.epoch(1, times(10), &[]).await.0.is_empty());
        assert_eq!(
            task.epoch(2, times(11), &[]).await.0,
            [row(1, "timeout", 2)]
        );
        // The handler removed the state: the group starts again.
        let (out, _) = task.epoch(3, times(12), &[(1, 50, None)]).await;
        assert_eq!(out, [row(1, "data", 1)]);
    }
}

#[tokio::test]
async fn a_call_that_updates_a_due_group_replaces_its_timeout() {
    let kind = ProcessorKind::GroupState(GroupStateTimeout::ProcessingTime);
    let mut task = Query::new(kind, TIMERS).whole(&[]).await;
    task.epoch(0, at_ms(1), &[(1, 10, None), (2, 10, None)])
        .await;
    let (out, _) = task.epoch(1, at_ms(20), &[(1, 30, None)]).await;
    assert_eq!(out, [row(1, "data", 2), row(2, "timeout", 1)]);
}

#[tokio::test]
async fn a_due_timer_registered_by_a_timer_fires_in_the_next_epoch() {
    let script = Script {
        again_ms: Some(5),
        ..TIMERS
    };
    let mut task = Query::new(PROCESSING, script).whole(&[]).await;
    // Registered with the data and already due: the same epoch fires it, but not the one it registers.
    let (out, _) = task.epoch(0, at_ms(100), &[(1, 10, None)]).await;
    assert_eq!(out, [row(1, "data", 1), row(1, "timer", 10)]);
    assert_eq!(
        task.epoch(1, at_ms(100), &[]).await.0,
        [row(1, "timer", 15)]
    );
    assert_eq!(
        task.epoch(2, at_ms(100), &[]).await.0,
        [row(1, "timer", 20)]
    );
}

#[tokio::test]
async fn a_call_that_changes_nothing_keeps_the_timeout() {
    let kind = ProcessorKind::GroupState(GroupStateTimeout::ProcessingTime);
    let script = Script {
        keeps: true,
        ..TIMERS
    };
    let mut task = Query::new(kind, script).whole(&[]).await;
    task.epoch(0, at_ms(1), &[(1, 10, None)]).await;
    // The group is due and has data: both calls come in one epoch, as in Spark.
    let (out, _) = task.epoch(1, at_ms(20), &[(1, 30, None)]).await;
    assert_eq!(out, [row(1, "kept", 1), row(1, "timeout", 1)]);
    // The timed-out call kept the timeout as well: once in every epoch that follows.
    for epoch in 2..4 {
        assert_eq!(
            task.epoch(epoch, at_ms(20), &[]).await.0,
            [row(1, "timeout", 1)]
        );
    }
}

#[tokio::test]
async fn a_due_timeout_set_by_a_timed_out_group_waits_for_the_next_epoch() {
    let kind = ProcessorKind::GroupState(GroupStateTimeout::ProcessingTime);
    let script = Script {
        again_ms: Some(5),
        ..TIMERS
    };
    let mut task = Query::new(kind, script).whole(&[]).await;
    task.epoch(0, at_ms(1), &[(1, 10, None)]).await;
    // 10, then 15, then 20, which is not before 20.
    for epoch in 1..3 {
        assert_eq!(
            task.epoch(epoch, at_ms(20), &[]).await.0,
            [row(1, "timeout", 1)]
        );
    }
    assert!(task.epoch(3, at_ms(20), &[]).await.0.is_empty());
}

#[tokio::test]
async fn an_update_without_a_timeout_ends_the_old_one() {
    let kind = ProcessorKind::GroupState(GroupStateTimeout::ProcessingTime);
    let first = Query::new(kind, TIMERS);
    let mut task = first.whole(&[]).await;
    let (_, snapshots) = task.epoch(0, at_ms(1), &[(1, 10, None)]).await;
    let second = Query {
        script: Script::default(),
        ..first
    };
    let mut task = second.whole(&snapshots).await;
    let (out, _) = task.epoch(1, at_ms(5), &[(1, 30, None)]).await;
    assert_eq!(out, [row(1, "data", 2)]);
    // The old time stays the answer (too early, which `next_due_ms` allows) until an epoch looks for it.
    assert!(task.epoch(2, at_ms(50), &[]).await.0.is_empty());
    assert_eq!(next_due_ms(&mut task.local).unwrap(), None);
}

#[tokio::test]
async fn epochs_without_data_run_when_spark_runs_them() {
    let kinds = [
        (
            ProcessorKind::TransformWithState(TimeMode::None),
            NoDataEpoch::OnWatermarkAdvance,
        ),
        (
            ProcessorKind::TransformWithState(TimeMode::EventTime),
            NoDataEpoch::OnWatermarkAdvance,
        ),
        (PROCESSING, NoDataEpoch::Always),
        (
            ProcessorKind::GroupState(GroupStateTimeout::None),
            NoDataEpoch::Never,
        ),
        (
            ProcessorKind::GroupState(GroupStateTimeout::EventTime),
            NoDataEpoch::OnWatermarkAdvance,
        ),
        (
            ProcessorKind::GroupState(GroupStateTimeout::ProcessingTime),
            NoDataEpoch::Always,
        ),
    ];
    for (kind, expected) in kinds {
        let task = Query::new(kind, Script::default()).whole(&[]).await;
        assert_eq!(task.operator.no_data_epoch(), expected, "{kind:?}");
    }
}

#[tokio::test]
async fn late_rows_are_dropped_only_when_the_watermark_is_the_clock() {
    let kinds = [
        (ProcessorKind::TransformWithState(TimeMode::EventTime), true),
        (ProcessorKind::TransformWithState(TimeMode::None), false),
        (
            ProcessorKind::TransformWithState(TimeMode::ProcessingTime),
            false,
        ),
        (
            ProcessorKind::GroupState(GroupStateTimeout::EventTime),
            true,
        ),
        (ProcessorKind::GroupState(GroupStateTimeout::None), false),
        (
            ProcessorKind::GroupState(GroupStateTimeout::ProcessingTime),
            false,
        ),
    ];
    let times = Times {
        batch: 0,
        late: 100,
        eviction: 100,
    };
    let data = [
        (1, 0, Some(99)),
        (2, 0, Some(100)),
        (3, 0, Some(101)),
        (4, 0, None),
    ];
    for (kind, drops) in kinds {
        let mut task = Query::new(kind, Script::default()).whole(&[]).await;
        let (out, _) = task.epoch(0, times, &data).await;
        let keys = if drops { 3..5 } else { 1..5 };
        let expected: Vec<Row> = keys.map(|key| row(key, "data", 1)).collect();
        assert_eq!(out, expected, "{kind:?}");
    }
}

// ---- T3: what the server refuses ----

fn condition<T: std::fmt::Debug>(result: Result<T>) -> String {
    result.unwrap_err().to_string()
}

/// Runs a check in `init` and one in the first data call.
#[derive(Default)]
struct Checks {
    /// The call is `Call::Complete`, which has no keys.
    complete: bool,
}

impl ProcessorCaller for Checks {
    fn open<'a>(
        &'a mut self,
        _spec: &'a ProcessorSpec,
        state: &'a mut KeyedStateServer,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let list = state.define(variable("list", VariableKind::List))?;
            assert_eq!(list, VariableId(0));
            state.define(variable("map", VariableKind::Map))?;
            let twice = condition(state.define(variable("list", VariableKind::Value)));
            assert!(
                twice.contains("STATEFUL_PROCESSOR_DUPLICATE_STATE_VARIABLE_DEFINED"),
                "{twice}"
            );
            let mut no_key = variable("bad", VariableKind::Map);
            no_key.key_schema = None;
            assert!(state.define(no_key).is_err());
            let early = condition(state.register_timer(1).await);
            assert!(
                early.contains(
                    "STATEFUL_PROCESSOR_CANNOT_PERFORM_OPERATION_WITH_INVALID_HANDLE_STATE"
                ),
                "{early}"
            );
            Ok(())
        })
    }

    fn start(&mut self, call: Call) -> Result<()> {
        self.complete = matches!(call, Call::Complete);
        Ok(())
    }

    fn step<'a>(&'a mut self, state: &'a mut KeyedStateServer) -> BoxFuture<'a, Result<CallStep>> {
        Box::pin(async move {
            let (list, map) = (VariableId(0), VariableId(1));
            if self.complete {
                return Ok(CallStep::Done);
            }
            state.set_key(0)?;
            let late = condition(state.define(variable("late", VariableKind::Value)));
            assert!(
                late.contains(
                    "STATEFUL_PROCESSOR_CANNOT_PERFORM_OPERATION_WITH_INVALID_HANDLE_STATE"
                ),
                "{late}"
            );
            assert!(state.set_key(1).is_err());
            assert!(state.list_len(list).await.is_err(), "no current key");
            state.set_key(0)?;
            assert!(state.value(list).await.is_err(), "another kind");
            assert!(state.value(VariableId(9)).await.is_err());

            let items: Vec<Bytes> = [&b"b"[..], b"a"].map(Bytes::from_static).to_vec();
            state.list_append(list, &items).await?;
            state.list_append(list, &items[..1]).await?;
            assert_eq!(state.list_len(list).await?, 3);
            let iterator = state.list_iterator(list)?;
            let page = state.next_page(iterator).await?;
            assert!(matches!(page, Some(StatePage::Values(v)) if v == [&b"b"[..], b"a", b"b"]));
            assert!(state.next_page(iterator).await?.is_none());
            state.list_put(list, &items[1..]).await?;
            assert_eq!(state.list_len(list).await?, 1);
            let empty = condition(state.list_append(list, &[]).await);
            assert!(
                empty.contains("ILLEGAL_STATE_STORE_VALUE.EMPTY_LIST_VALUE"),
                "{empty}"
            );
            let empty = condition(state.list_put(list, &[]).await);
            assert!(
                empty.contains("ILLEGAL_STATE_STORE_VALUE.EMPTY_LIST_VALUE"),
                "{empty}"
            );
            assert_eq!(
                state.list_len(list).await?,
                1,
                "a refused put keeps the list"
            );
            state.list_clear(list).await?;
            assert_eq!(state.list_len(list).await?, 0);

            assert!(!state.map_exists(map).await?);
            state.map_put(map, b"y", b"2").await?;
            state.map_put(map, b"x", b"1").await?;
            state.map_put(map, b"z", b"3").await?;
            state.map_remove(map, b"z")?;
            assert_eq!(state.map_get(map, b"y").await?.as_deref(), Some(&b"2"[..]));
            assert_eq!(state.map_get(map, b"z").await?, None);
            let iterator = state.map_iterator(map)?;
            let Some(StatePage::Entries(entries)) = state.next_page(iterator).await? else {
                panic!("a map gives entries");
            };
            let keys: Vec<&[u8]> = entries.iter().map(|entry| entry.0.as_ref()).collect();
            assert_eq!(keys, [b"x", b"y"]);
            state.map_clear(map).await?;
            assert!(!state.map_exists(map).await?);

            for ms in [30, 10, 20, 10] {
                state.register_timer(ms).await?;
            }
            state.delete_timer(20)?;
            state.delete_timer(99)?;
            let iterator = state.timer_iterator()?;
            let page = state.next_page(iterator).await?;
            assert!(matches!(page, Some(StatePage::Timers(ms)) if ms == [10, 30]));
            assert!(state.group_state().await.is_err(), "not a group state");
            Ok(CallStep::Done)
        })
    }
}

#[tokio::test]
async fn the_server_serves_every_kind_of_state_and_refuses_misuse() {
    let query = Query::new(PROCESSING, TIMERS);
    let operator = StatefulOperator::new(checks_spec(&query)).unwrap();
    let local = operator.local_state(&context(0..KEY_GROUPS)).await.unwrap();
    let mut task = TaskRun { operator, local };
    let (out, _) = task.epoch(0, at_ms(1), &[(1, 1, None)]).await;
    assert!(out.is_empty());
    let names: Vec<String> = state_definitions(&mut task.local)
        .unwrap()
        .into_iter()
        .map(|variable| variable.name)
        .collect();
    assert_eq!(names, ["list", "map"]);
}

#[tokio::test]
async fn timers_need_a_time_mode() {
    let kind = ProcessorKind::TransformWithState(TimeMode::None);
    let mut task = Query::new(kind, TIMERS).whole(&[]).await;
    task.start(0, at_ms(1)).await;
    task.feed(0, &rows(&[(1, 1, None)]));
    let error = condition(task.end(0, BarrierKind::Checkpoint).await);
    assert!(
        error.contains("STATEFUL_PROCESSOR_CANNOT_PERFORM_OPERATION_WITH_INVALID_TIME_MODE")
            && error.contains("timeMode=NoTime"),
        "{error}"
    );
}

#[tokio::test]
async fn the_operator_refuses_rows_and_barriers_outside_their_epoch() {
    let mut task = Query::new(PROCESSING, TIMERS).whole(&[]).await;
    let early = task
        .operator
        .process(0, &rows(&[(1, 1, None)]), &mut task.local);
    assert!(early.is_err());
    task.start(4, at_ms(1)).await;
    assert!(task.end(5, BarrierKind::Checkpoint).await.is_err());
}

// ---- T4, T6: failures and replays ----

#[tokio::test]
async fn a_call_that_fails_half_way_leaves_the_last_committed_state() {
    let query = Query::new(PROCESSING, Script::default());
    let mut task = query.whole(&[]).await;
    let first = [(1, 0, None), (2, 0, None), (3, 0, None)];
    let (_, snapshots) = task.epoch(0, at_ms(1), &first).await;

    // The second of the epoch's calls fails after its writes.
    query.steps_left.store(1, Ordering::SeqCst);
    task.start(1, at_ms(2)).await;
    task.feed(0, &rows(&first));
    assert!(task.end(1, BarrierKind::Checkpoint).await.is_err());
    drop(task);

    query.steps_left.store(usize::MAX, Ordering::SeqCst);
    let mut task = query.whole(&snapshots).await;
    let (out, _) = task.epoch(1, at_ms(2), &first).await;
    assert_eq!(out, [1, 2, 3].map(|key| row(key, "data", 2)));
}

#[tokio::test]
async fn a_timer_whose_epoch_did_not_commit_fires_again_in_the_replay() {
    let query = Query::new(PROCESSING, TIMERS);
    let mut task = query.whole(&[]).await;
    let (_, snapshots) = task.epoch(0, at_ms(1), &[(1, 10, None)]).await;

    // The timer's output has left, the task ends before the commit.
    task.start(1, at_ms(10)).await;
    let barrier = EmitTrigger::Barrier(BarrierFrame {
        epoch: EpochId(1),
        kind: BarrierKind::Checkpoint,
    });
    let step = task.operator.emit(&barrier, &mut task.local).await.unwrap();
    assert!(matches!(step, EmitStep::Batch(_)));
    drop(task);

    let mut task = query.whole(&snapshots).await;
    assert_eq!(next_due_ms(&mut task.local).unwrap(), Some(10));
    let (out, snapshots) = task.epoch(1, at_ms(10), &[]).await;
    assert_eq!(out, [row(1, "timer", 10)]);
    drop(task);

    // Committed: it does not fire a third time.
    let mut task = query.whole(&snapshots).await;
    assert!(task.epoch(2, at_ms(11), &[]).await.0.is_empty());
}

#[tokio::test]
async fn epochs_without_a_checkpoint_keep_their_state_in_the_task() {
    let query = Query::new(PROCESSING, Script::default());
    let mut task = query.whole(&[]).await;
    for epoch in 0..3 {
        task.start(epoch, at_ms(1)).await;
        task.feed(0, &rows(&[(1, 0, None)]));
        let (out, _) = task.end(epoch, BarrierKind::EpochOnly).await.unwrap();
        assert_eq!(out, [row(1, "data", i64::try_from(epoch).unwrap() + 1)]);
    }
    let (_, snapshots) = task.epoch(3, at_ms(1), &[]).await;
    let mut task = query.whole(&snapshots).await;
    let (out, _) = task.epoch(4, at_ms(1), &[(1, 0, None)]).await;
    assert_eq!(out, [row(1, "data", 4)]);
}

// ---- T7: rescale ----

#[tokio::test]
async fn open_timers_and_state_survive_a_rescale_from_one_to_three_tasks() {
    let query = Query::new(PROCESSING, TIMERS);
    let mut one = query.whole(&[]).await;
    let data: Vec<_> = (0..200).map(|key| (key, 10 + key % 2, None)).collect();
    let (_, snapshots) = one.epoch(0, at_ms(1), &data).await;
    drop(one);

    let third = KEY_GROUPS / 3;
    let mut fired = Vec::new();
    for groups in [0..third, third..2 * third, 2 * third..KEY_GROUPS] {
        let mut task = query.task(groups, &snapshots).await;
        let (out, _) = task.epoch(1, at_ms(10), &[]).await;
        assert!(!out.is_empty() && out.len() < 100);
        fired.extend(out);
    }
    fired.sort();
    let even: Vec<_> = (0..200)
        .step_by(2)
        .map(|key| row(key, "timer", 10))
        .collect();
    assert_eq!(fired, even);
}

#[tokio::test]
async fn a_restore_needs_a_snapshot_that_covers_the_task() {
    let query = Query::new(PROCESSING, TIMERS);
    let half = KEY_GROUPS / 2;
    let mut task = query.task(0..half, &[]).await;
    let (_, snapshots) = task.epoch(0, at_ms(1), &[]).await;
    let operator = StatefulOperator::new(StatefulOperatorSpec {
        restore: RestoreFrom::for_tests(&snapshots),
        ..checks_spec(&query)
    })
    .unwrap();
    assert!(operator.local_state(&context(0..KEY_GROUPS)).await.is_err());
}

/// Defines its variables in `init` and does nothing else.
struct Defines(Vec<VariableDefinition>);

impl ProcessorCaller for Defines {
    fn open<'a>(
        &'a mut self,
        _spec: &'a ProcessorSpec,
        state: &'a mut KeyedStateServer,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for definition in &self.0 {
                state.define(definition.clone())?;
            }
            Ok(())
        })
    }

    fn start(&mut self, _call: Call) -> Result<()> {
        Ok(())
    }

    fn step<'a>(&'a mut self, _state: &'a mut KeyedStateServer) -> BoxFuture<'a, Result<CallStep>> {
        Box::pin(async { Ok(CallStep::Done) })
    }
}

#[tokio::test]
async fn a_restart_refuses_a_variable_of_another_kind_or_schema() {
    let query = Query::new(PROCESSING, Script::default());
    let open = async |definitions: Vec<VariableDefinition>, restore: &[StateSnapshot]| {
        let operator = StatefulOperator::new(StatefulOperatorSpec {
            restore: RestoreFrom::for_tests(restore),
            callers: Arc::new(move || {
                Ok(Box::new(Defines(definitions.clone())) as Box<dyn ProcessorCaller>)
            }),
            ..checks_spec(&query)
        })
        .unwrap();
        TaskRun::opened(operator, 0..KEY_GROUPS).await
    };
    let (seen, by_name) = (
        variable("seen", VariableKind::Value),
        variable("by_name", VariableKind::Map),
    );
    let mut task = open(vec![seen.clone(), by_name.clone()], &[])
        .await
        .unwrap();
    let (_, first) = task.epoch(0, at_ms(1), &[(1, 1, None)]).await;

    let schema = |name: &str, data_type, nullable| -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(name, data_type, nullable)]))
    };
    let value = |value_schema| VariableDefinition {
        value_schema,
        ..seen.clone()
    };
    let key = |key_schema| VariableDefinition {
        key_schema: Some(key_schema),
        ..by_name.clone()
    };
    let stored = &by_name.value_schema.field(0).clone();
    let (long, text) = (ArrowType::Int64, ArrowType::Utf8);
    const KEY: &str = "STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE";
    const VALUE: &str = "STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE";
    const KIND: &str = "STATE_STORE_INVALID_VARIABLE_TYPE_CHANGE";
    // Spark 4.2.0's answers: the golden case `tws_restart_changes_a_variable`.
    let changes = [
        (variable("seen", VariableKind::List), Some(KIND)),
        (variable("seen", VariableKind::Map), Some(KEY)),
        (variable("by_name", VariableKind::Value), Some(KEY)),
        (
            key(schema("value", text.clone(), stored.is_nullable())),
            Some(KEY),
        ),
        (
            value(schema("value", text, stored.is_nullable())),
            Some(VALUE),
        ),
        (
            value(schema("other", long.clone(), stored.is_nullable())),
            None,
        ),
        (
            key(schema("other", long.clone(), stored.is_nullable())),
            None,
        ),
        (value(schema("value", long.clone(), false)), None),
        (
            VariableDefinition {
                ttl_ms: Some(5),
                ..seen.clone()
            },
            Some(VALUE),
        ),
    ];
    for (definition, class) in changes {
        let opened = open(vec![definition.clone()], &first).await;
        let error = opened.err().map(|error| error.to_string());
        match class {
            None => assert_eq!(error, None, "{definition:?}"),
            Some(class) => assert!(
                error.as_ref().is_some_and(|error| error.contains(class)),
                "{definition:?}: {error:?}"
            ),
        }
    }

    // An accepted change leaves the first definition in place: what it allows, a later start may still use.
    let narrowed = value(schema("value", long.clone(), false));
    let mut task = open(vec![narrowed], &first).await.unwrap();
    let (_, later) = task.epoch(1, at_ms(2), &[(1, 1, None)]).await;
    assert!(open(vec![seen.clone()], &later).await.is_ok());

    // A variable that `init` leaves out keeps its definition, so a later start still checks it.
    let added = variable("added", VariableKind::Value);
    let mut task = open(vec![seen.clone(), added], &first).await.unwrap();
    let (_, second) = task.epoch(1, at_ms(2), &[(1, 1, None)]).await;
    assert!(open(vec![seen, by_name], &second).await.is_ok());
    let refused = open(vec![variable("by_name", VariableKind::Value)], &second).await;
    assert!(refused.is_err());
}

#[tokio::test]
async fn a_restart_refuses_another_time_or_output_mode() {
    let query = Query::new(PROCESSING, Script::default());
    let open = async |kind, output_mode, restore: &[StateSnapshot]| {
        let mut spec = checks_spec(&query);
        spec.processor.kind = kind;
        spec.processor.output_mode = output_mode;
        spec.restore = RestoreFrom::for_tests(restore);
        spec.callers = Arc::new(|| Ok(Box::new(Defines(vec![])) as Box<dyn ProcessorCaller>));
        let operator = StatefulOperator::new(spec).unwrap();
        TaskRun::opened(operator, 0..KEY_GROUPS).await
    };
    let mut task = open(PROCESSING, OutputMode::Update, &[]).await.unwrap();
    let (_, first) = task.epoch(0, at_ms(1), &[(1, 1, None)]).await;
    assert!(open(PROCESSING, OutputMode::Update, &first).await.is_ok());

    let timeless = ProcessorKind::TransformWithState(TimeMode::None);
    for (kind, output_mode, text) in [
        (
            timeless,
            OutputMode::Update,
            "Cannot change timeMode from ProcessingTime to NoTime",
        ),
        (
            timeless,
            OutputMode::Append,
            "Cannot change timeMode from ProcessingTime to NoTime",
        ),
        (
            PROCESSING,
            OutputMode::Append,
            "Cannot change outputMode from Update to Append",
        ),
    ] {
        let error = open(kind, output_mode, &first)
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(
            error.contains("STATE_STORE_INVALID_CONFIG_AFTER_RESTART") && error.contains(text),
            "{error}"
        );
    }
}

/// Builds before the release of 0.4.0 kept timers in another order, and no modes.
#[tokio::test]
async fn a_checkpoint_without_modes_is_refused_by_name() {
    let query = Query::new(PROCESSING, Script::default());
    let open = async |kind, restore: &[StateSnapshot]| {
        let mut spec = checks_spec(&query);
        spec.processor.kind = kind;
        spec.restore = RestoreFrom::for_tests(restore);
        spec.callers = Arc::new(|| Ok(Box::new(Defines(vec![])) as Box<dyn ProcessorCaller>));
        let operator = StatefulOperator::new(spec).unwrap();
        TaskRun::opened(operator, 0..KEY_GROUPS).await
    };
    // Group state has no modes either, so its checkpoint looks like one of such a build.
    let groups = ProcessorKind::GroupState(GroupStateTimeout::None);
    let mut task = open(groups, &[]).await.unwrap();
    let (_, without) = task.epoch(0, at_ms(1), &[(1, 1, None)]).await;
    assert!(open(groups, &without).await.is_ok());

    let error = open(PROCESSING, &without).await.err().unwrap();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_STREAM_STATE_OF_DEVELOPMENT_BUILD"
    );
    // What a failed query shows: an error's own message, without its causes.
    let text = error.to_string();
    assert!(text.contains("development build before 0.4.0"), "{text}");
    assert!(text.contains("new checkpoint location"), "{text}");
}

fn checks_spec(query: &Query) -> StatefulOperatorSpec {
    StatefulOperatorSpec {
        operator: StateOperatorId(3),
        layout: layout(),
        processor: ProcessorSpec {
            kind: query.kind,
            event_time_ttl: false,
            output_mode: OutputMode::Update,
            key_fields: vec![int("k")].into(),
            input_schema: input_schema(),
            output_schema: output_schema(),
            initial_state_schema: None,
        },
        key_ordinals: vec![0],
        key_types: vec![DataType::Long],
        initial_state_key_ordinals: vec![],
        event_time: None,
        backend: Arc::clone(&query.backend),
        restore: None,
        callers: Arc::new(|| Ok(Box::new(Checks::default()) as Box<dyn ProcessorCaller>)),
        max_rows_per_call: 10,
    }
}

// ---- The initial state ----

#[tokio::test]
async fn the_initial_state_comes_before_the_data_and_only_once() {
    let mut query = Query::new(PROCESSING, Script::default());
    query.with_initial = true;
    let mut task = query.whole(&[]).await;
    task.start(0, at_ms(1)).await;
    task.feed(0, &rows(&[(1, 0, None), (3, 0, None)]));
    task.feed(1, &initial(&[(1, 40), (2, 50)]));
    let (out, snapshots) = task.end(0, BarrierKind::Checkpoint).await.unwrap();
    assert_eq!(out, [row(1, "data", 41), row(3, "data", 1)]);

    let mut task = query.whole(&snapshots).await;
    let (out, _) = task.epoch(1, at_ms(2), &[(2, 0, None)]).await;
    assert_eq!(out, [row(2, "data", 51)]);
}

#[tokio::test]
async fn a_new_query_reads_the_initial_rows_and_a_restored_one_does_not() {
    let table = Arc::new(InitialTable {
        rows: vec![(1, 40), (2, 50)],
        ..InitialTable::default()
    });
    let mut query = Query::new(PROCESSING, Script::default());
    query.with_initial = true;
    query.initial_table = Some(Arc::clone(&table));
    let mut task = query.whole(&[]).await;
    task.start(0, at_ms(1)).await;
    task.feed(0, &rows(&[(1, 0, None), (3, 0, None)]));
    let (out, snapshots) = task.end(0, BarrierKind::Checkpoint).await.unwrap();
    assert_eq!(out, [row(1, "data", 41), row(3, "data", 1)]);

    let mut task = query.whole(&snapshots).await;
    let (out, _) = task.epoch(1, at_ms(2), &[(2, 0, None)]).await;
    assert_eq!(out, [row(2, "data", 51)]);
    assert_eq!(table.reads.load(Ordering::Relaxed), 1);
}

/// Every task reads all the rows and keeps its own; state of another task's key group is an error of the backend.
#[tokio::test]
async fn a_task_keeps_the_initial_rows_of_its_key_groups() {
    let keys: Vec<i64> = (0..40).collect();
    let mut query = Query::new(PROCESSING, Script::default());
    query.with_initial = true;
    query.initial_table = Some(Arc::new(InitialTable {
        rows: keys.iter().map(|&key| (key, 100)).collect(),
        ..InitialTable::default()
    }));
    let column: ArrayRef = Arc::new(Int64Array::from(keys.clone()));
    let key_groups = (NormKeyEncoder::new(&[DataType::Long]).unwrap())
        .key_groups(&[column], keys.len())
        .unwrap();
    let mut started = 0;
    for groups in [0..KEY_GROUPS / 2, KEY_GROUPS / 2..KEY_GROUPS] {
        let data: Vec<_> = (keys.iter().zip(&key_groups))
            .filter(|(_, group)| groups.contains(&u32::from(**group)))
            .map(|(&key, _)| (key, 0, None))
            .collect();
        let mut task = query.task(groups, &[]).await;
        let (out, _) = task.epoch(0, at_ms(1), &data).await;
        let expected: Vec<_> = data.iter().map(|row_| row(row_.0, "data", 101)).collect();
        assert_eq!(out, expected);
        started += out.len();
    }
    assert_eq!(started, keys.len());
}

/// A caller may hold the session's last Python worker for the query's life, and the plan of the initial rows may need
/// one: all the stages of a chain read before the first takes a caller.
#[tokio::test]
async fn the_initial_rows_of_every_stage_are_read_before_a_caller_is_taken() {
    let free = Arc::new(AtomicUsize::new(1));
    let query = Query::new(PROCESSING, Script::default());
    let stage = || {
        let (reads, takes) = (Arc::clone(&free), Arc::clone(&free));
        let mut spec = checks_spec(&query);
        spec.processor.initial_state_schema = Some(initial_schema());
        spec.initial_state_key_ordinals = vec![0];
        spec.callers = Arc::new(move || {
            takes.store(0, Ordering::Relaxed);
            Ok(Box::new(Defines(vec![])) as Box<dyn ProcessorCaller>)
        });
        let rows: Arc<dyn InitialRows> = Arc::new(NeedsWorker(reads));
        (StatefulOperator::new(spec).unwrap())
            .with_initial_rows(rows)
            .unwrap()
    };
    let mut tasks = Vec::new();
    for operator in [stage(), stage()] {
        let local = operator.local_state(&context(0..KEY_GROUPS)).await.unwrap();
        tasks.push(TaskRun { operator, local });
    }
    assert_eq!(free.load(Ordering::Relaxed), 1);
    for task in &mut tasks {
        task.start(0, at_ms(1)).await;
    }
    assert_eq!(free.load(Ordering::Relaxed), 0);
}

/// Initial rows, none, that can be read only while a worker is free.
#[derive(Debug)]
struct NeedsWorker(Arc<AtomicUsize>);

impl InitialRows for NeedsWorker {
    fn read<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
    ) -> BoxFuture<'a, Result<BoxStream<'static, Result<RecordBatch>>>> {
        let free = self.0.load(Ordering::Relaxed) > 0;
        Box::pin(async move {
            if free {
                Ok(futures::stream::empty().boxed())
            } else {
                Err(super::layout::internal("no worker is free"))
            }
        })
    }
}
