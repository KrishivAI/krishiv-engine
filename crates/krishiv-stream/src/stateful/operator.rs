// SPDX-License-Identifier: Apache-2.0
//! [`StatefulOperator`]: buffers an epoch's rows and calls the user's code at the barrier.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use arrow_data::ArrayData;
use arrow_schema::{DataType as ArrowType, SchemaRef, TimeUnit};
use arrow_select::filter::filter_record_batch;
use arrow_select::interleave::interleave_record_batch;
use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use krishiv_exec::exchange::stream::BarrierKind;
use krishiv_exec::rows::norm_key::NormKeyEncoder;
use krishiv_exec::rows::row_value::encode_row;
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_memory::Reservation;
use krishiv_state::{KeyGroup, StateBackend, StateOperatorId};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, NoDataEpoch};

use super::initial::{InitialRows, of_groups};
use super::layout::{Layout, STATE_NAME, internal};
use super::overlay::Store;
use super::server::{HandleState, KeyedStateServer, VariableDefinition};
use super::timers::Firing;
use super::{
    Call, CallStep, ExpiredKey, GroupStateTimeout, KeyRows, KeySpan, ProcessorCaller,
    ProcessorKind, ProcessorSpec, SharedCallerFactory, StateKey, TimeMode,
};
use crate::context::StreamTaskContext;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::state_layout::{OperatorLayout, RestoreFrom, open_state};

/// The input port of the initial state.
const INITIAL_STATE: u32 = 1;
/// The most rows of one chunk of a call.
const CHUNK_ROWS: usize = 8_192;

/// What a [`StatefulOperator`] is made of.
pub struct StatefulOperatorSpec {
    /// The operator's id in the state.
    pub operator: StateOperatorId,
    /// The slot of its state, [`StatefulOperator::state_name`].
    pub layout: OperatorLayout,
    /// What the user's code is.
    pub processor: ProcessorSpec,
    /// The grouping columns in the input.
    pub key_ordinals: Vec<usize>,
    /// The types of the grouping columns.
    pub key_types: Vec<DataType>,
    /// The grouping columns in the initial state; empty without one.
    pub initial_state_key_ordinals: Vec<usize>,
    /// The event-time column of an input with a watermark. Rows at or before the watermark are late, and dropped when
    /// [`ProcessorKind::drops_late_rows`].
    pub event_time: Option<usize>,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The checkpoint to restore; `None` for a new query.
    pub restore: Option<RestoreFrom>,
    /// Makes the callers of the user's code.
    pub callers: SharedCallerFactory,
    /// A call ends with the key that brings it to so many rows.
    pub max_rows_per_call: usize,
}

/// The operator of `transformWithState` and `applyInPandasWithState`.
pub struct StatefulOperator {
    spec: StatefulOperatorSpec,
    initial_rows: Option<Arc<dyn InitialRows>>,
}

impl fmt::Debug for StatefulOperator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StatefulOperator")
            .field("spec", &self.spec)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for StatefulOperatorSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StatefulOperatorSpec")
            .field("operator", &self.operator)
            .field("processor", &self.processor)
            .field("key_ordinals", &self.key_ordinals)
            .field("event_time", &self.event_time)
            .finish_non_exhaustive()
    }
}

impl StatefulOperator {
    /// An operator.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key columns or the event-time column do not fit the schemas.
    pub fn new(spec: StatefulOperatorSpec) -> Result<Self> {
        let processor = &spec.processor;
        check_keys(&processor.input_schema, &spec.key_ordinals, processor)?;
        if spec.key_types.len() != spec.key_ordinals.len() {
            return Err(internal("a stateful operator needs a type per key column"));
        }
        match &processor.initial_state_schema {
            Some(schema) => check_keys(schema, &spec.initial_state_key_ordinals, processor)?,
            None if spec.initial_state_key_ordinals.is_empty() => {}
            None => return Err(internal("initial state keys without an initial state")),
        }
        if let Some(at) = spec.event_time {
            let field = processor.input_schema.fields().get(at);
            if !field.is_some_and(|field| {
                matches!(
                    field.data_type(),
                    ArrowType::Timestamp(TimeUnit::Microsecond, _)
                )
            }) {
                return Err(internal(
                    "the event time of a stateful operator is a timestamp in microseconds",
                ));
            }
        }
        if spec.max_rows_per_call == 0 {
            return Err(internal("a call of a stateful operator needs rows"));
        }
        Ok(Self {
            spec,
            initial_rows: None,
        })
    }

    /// The operator reading its initial state from `rows` when a new query opens its state, not from its input 1.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the processor takes no initial state.
    pub fn with_initial_rows(mut self, rows: Arc<dyn InitialRows>) -> Result<Self> {
        if self.spec.processor.initial_state_schema.is_none() {
            return Err(internal("initial rows without an initial state"));
        }
        self.initial_rows = Some(rows);
        Ok(self)
    }

    /// The rows of the initial state that belong to the task.
    async fn read_initial(
        &self,
        rows: &dyn InitialRows,
        ctx: &StreamTaskContext,
        encoder: &NormKeyEncoder,
        server: &mut KeyedStateServer,
    ) -> Result<Buffer> {
        let mut buffer = Buffer::default();
        let mut batches = rows.read(ctx).await?;
        while let Some(data) = batches.next().await {
            let data = data?;
            let columns = key_columns(&data, &self.spec.initial_state_key_ordinals);
            let data = of_groups(data, &columns, encoder, &ctx.key_groups)?;
            if data.num_rows() > 0 {
                let bytes = data.get_array_memory_size();
                server.store.memory().try_grow(bytes)?;
                buffer.charged += bytes;
                buffer.batches.push(data);
            }
        }
        Ok(buffer)
    }

    /// The name of the operator's one state for keys of `key_types`.
    ///
    /// # Errors
    /// Those of [`NormKeyEncoder::new`] for a type that cannot be a key.
    pub fn state_name(key_types: &[DataType]) -> Result<String> {
        Ok(NormKeyEncoder::new(key_types)?.state_name(STATE_NAME))
    }

    /// Opens the state of a task and reads its initial rows, but takes no caller: a caller may hold a Python worker for
    /// the query's life, and the plan of the initial rows may need one of the same session. The stages of a chain all
    /// open before the first [`EmitTrigger::EpochStart`], which takes the callers ([`Self::start_caller`]). Tasks that
    /// run side by side would need the same order between them; a stateful query has one task
    /// ([`LoweredQuery::tasks`](crate::lower::LoweredQuery::tasks)).
    async fn open(&self, ctx: &StreamTaskContext) -> Result<Task> {
        let spec = &self.spec;
        let encoder = NormKeyEncoder::new(&spec.key_types)?;
        let place = spec.layout.place(&encoder.state_name(STATE_NAME))?;
        let groups = ctx.key_groups.clone();
        let restores = (spec.restore.as_ref()).is_some_and(|r| !r.snapshots.is_empty());
        let backend = spec.backend.as_ref();
        let handle = open_state(
            backend,
            ctx,
            spec.operator,
            &spec.layout,
            spec.restore.as_ref(),
        )
        .await?;
        let store = Store::new(
            handle,
            ctx.exec.consumer().reservation(),
            ctx.released.clone(),
        );
        let layout = Layout {
            operator: spec.operator,
            slot: place.slot,
        };
        let mut server = KeyedStateServer::new(store, layout, spec.processor.kind, groups);
        server.event_time_ttl = spec.processor.event_time_ttl;
        if let Some(from) = spec.restore.as_ref().filter(|_| restores) {
            let own = (from.snapshots.iter()).filter(|s| {
                s.namespace.query == ctx.query && s.namespace.operator == spec.operator
            });
            server
                .load_definitions(own.map(|snapshot| &snapshot.groups))
                .await?;
            server.load_due().await?;
        }
        let takes_initial = !restores && spec.processor.initial_state_schema.is_some();
        let initial = match &self.initial_rows {
            Some(rows) if takes_initial => {
                self.read_initial(rows.as_ref(), ctx, &encoder, &mut server)
                    .await?
            }
            _ => Buffer::default(),
        };
        Ok(Task {
            server,
            caller: None,
            encoder,
            input: Buffer::default(),
            initial,
            takes_initial,
            epoch: None,
            phase: Phase::InitialState,
            sorted: None,
            firing: None,
            running: None,
        })
    }

    /// Takes the caller of a task and runs the user's `init`, once.
    async fn start_caller(&self, task: &mut Task) -> Result<()> {
        if task.caller.is_some() {
            return Ok(());
        }
        let processor = &self.spec.processor;
        let mut caller = self.spec.callers.caller()?;
        caller.open(processor, &mut task.server).await?;
        // After `init`: Spark names a changed variable before a changed mode.
        task.server.check_modes(processor.output_mode)?;
        task.server.handle_state = HandleState::Initialized;
        task.server.set_keys(Vec::new());
        task.caller = Some(caller);
        Ok(())
    }

    async fn barrier(&self, task: &mut Task) -> Result<Option<Batch>> {
        let no_caller = || internal("a stateful operator got a barrier before its first epoch");
        loop {
            if let Some(expired) = &task.running {
                let caller = task.caller.as_mut().ok_or_else(no_caller)?;
                match caller.step(&mut task.server).await? {
                    CallStep::Output(rows) => {
                        let schema = &self.spec.processor.output_schema;
                        if rows.schema().fields() != schema.fields() {
                            return Err(internal(format!(
                                "a stateful processor returned rows of the schema {:?}, not {schema:?}",
                                rows.schema()
                            )));
                        }
                        if rows.num_rows() > 0 {
                            return Ok(Some(Batch::new(rows)));
                        }
                    }
                    CallStep::Done => {
                        task.server.remove_fired(expired)?;
                        task.server.set_keys(Vec::new());
                        task.running = None;
                    }
                }
                continue;
            }
            let Some((call, expired)) = self.next_call(task).await? else {
                return Ok(None);
            };
            task.caller.as_mut().ok_or_else(no_caller)?.start(call)?;
            task.running = Some(expired);
        }
    }

    /// The next call of the epoch and the timers it handles.
    async fn next_call(&self, task: &mut Task) -> Result<Option<(Call, Vec<ExpiredKey>)>> {
        loop {
            match task.phase {
                Phase::InitialState => {
                    let keys = &self.spec.initial_state_key_ordinals;
                    if let Some(rows) = self.next_rows(task, keys)? {
                        return Ok(Some((Call::InitialState(rows), Vec::new())));
                    }
                    task.phase = Phase::Data;
                }
                Phase::Data => {
                    if let Some(rows) = self.next_rows(task, &self.spec.key_ordinals)? {
                        return Ok(Some((Call::Data(rows), Vec::new())));
                    }
                    task.phase = Phase::Expired;
                }
                Phase::Expired => {
                    if task.firing.is_none() {
                        task.server.handle_state = HandleState::DataProcessed;
                        task.firing = task.server.start_firing()?;
                    }
                    let expired = match &mut task.firing {
                        Some(firing) => task.server.next_due(firing).await?,
                        None => Vec::new(),
                    };
                    if expired.is_empty() {
                        task.server.end_firing();
                        task.firing = None;
                        task.phase = Phase::Complete;
                        continue;
                    }
                    let keys = expired.iter().map(|expired| expired.key.clone());
                    task.server.set_keys(keys.collect());
                    if matches!(self.spec.processor.kind, ProcessorKind::GroupState(_)) {
                        return Ok(Some((Call::TimedOut(expired), Vec::new())));
                    }
                    return Ok(Some((Call::Timers(expired.clone()), expired)));
                }
                Phase::Complete => {
                    task.phase = Phase::Commit;
                    if matches!(
                        self.spec.processor.kind,
                        ProcessorKind::TransformWithState(_)
                    ) {
                        task.server.handle_state = HandleState::TimerProcessed;
                        return Ok(Some((Call::Complete, Vec::new())));
                    }
                }
                Phase::Commit => return Ok(None),
            }
        }
    }

    /// The next rows of the buffer of the phase; at its end the buffer is dropped.
    fn next_rows(&self, task: &mut Task, key_ordinals: &[usize]) -> Result<Option<KeyRows>> {
        let sorted = match &mut task.sorted {
            Some(sorted) => sorted,
            None => {
                let buffer = match task.phase {
                    Phase::InitialState => &mut task.initial,
                    _ => &mut task.input,
                };
                let buffer = std::mem::take(buffer);
                let sorted = Sorted::new(buffer, key_ordinals, &task.encoder, &mut task.server)?;
                task.sorted.insert(sorted)
            }
        };
        // The rows of the call before are no longer used.
        let memory = task.server.store.memory();
        memory.shrink(std::mem::take(&mut sorted.call_charged));
        let max_rows = self.spec.max_rows_per_call;
        if let Some(rows) = sorted.next_call(key_ordinals, max_rows, memory)? {
            let keys = rows.keys.iter().map(|span| span.key.clone());
            task.server.set_keys(keys.collect());
            return Ok(Some(rows));
        }
        task.server.store.memory().shrink(sorted.charged);
        task.sorted = None;
        Ok(None)
    }
}

/// Checks that `ordinals` of `schema` are columns of the types of the processor's grouping columns.
fn check_keys(schema: &SchemaRef, ordinals: &[usize], processor: &ProcessorSpec) -> Result<()> {
    let types = |at: &usize| schema.fields().get(*at).map(|field| field.data_type());
    let own = processor
        .key_fields
        .iter()
        .map(|field| Some(field.data_type()));
    if ordinals.iter().map(types).eq(own) {
        Ok(())
    } else {
        Err(internal(
            "the key columns of a stateful operator do not have the types of its grouping columns",
        ))
    }
}

/// The rows of one input of an epoch.
#[derive(Default)]
struct Buffer {
    batches: Vec<RecordBatch>,
    /// The memory charged for them.
    charged: usize,
}

struct Entry {
    group: u16,
    user: Vec<u8>,
    batch: usize,
    row: usize,
}

/// A buffer sorted by key, over all key groups, as Spark sorts a partition. The rows of a key keep their order.
struct Sorted {
    batches: Vec<RecordBatch>,
    entries: Vec<Entry>,
    next: usize,
    charged: usize,
    /// The memory charged for the rows of the last call.
    call_charged: usize,
    /// The buffers of `batches`, which are charged already: the rows of a call can share them.
    held: HashSet<usize>,
}

impl Sorted {
    fn new(
        buffer: Buffer,
        key_ordinals: &[usize],
        encoder: &NormKeyEncoder,
        server: &mut KeyedStateServer,
    ) -> Result<Self> {
        let rows = buffer.batches.iter().map(RecordBatch::num_rows).sum();
        let entry_bytes = rows * size_of::<Entry>();
        server.store.memory().try_grow(entry_bytes)?;
        let mut charged = buffer.charged + entry_bytes;
        let mut entries = Vec::with_capacity(rows);
        for (batch, data) in buffer.batches.iter().enumerate() {
            let columns = key_columns(data, key_ordinals);
            let groups = encoder.key_groups(&columns, data.num_rows())?;
            let users = encoder.encode(&columns, data.num_rows())?;
            let bytes: usize = users.iter().map(Vec::len).sum();
            server.store.memory().try_grow(bytes)?;
            charged += bytes;
            let keys = groups.into_iter().zip(users).enumerate();
            entries.extend(keys.map(|(row, (group, user))| Entry {
                group,
                user,
                batch,
                row,
            }));
        }
        entries.sort_by(|a, b| a.user.cmp(&b.user));
        let mut held = HashSet::new();
        for batch in &buffer.batches {
            new_buffer_bytes(batch, &mut held);
        }
        Ok(Self {
            batches: buffer.batches,
            entries,
            next: 0,
            charged,
            call_charged: 0,
            held,
        })
    }

    /// The rows of the next keys, at least `max_rows` of them unless the buffer ends. They are charged to `memory`.
    fn next_call(
        &mut self,
        key_ordinals: &[usize],
        max_rows: usize,
        memory: &mut Reservation,
    ) -> Result<Option<KeyRows>> {
        let start = self.next;
        let mut keys = Vec::new();
        while let Some(first) = self.entries.get(self.next) {
            if self.next - start >= max_rows {
                break;
            }
            let from = self.next;
            let same = self.entries[from..]
                .iter()
                .take_while(|entry| entry.user == first.user);
            self.next += same.count();
            let columns = key_columns(&self.batches[first.batch], key_ordinals);
            let mut row = Vec::new();
            encode_row(&columns, first.row, &mut row)
                .map_err(|error| internal(format!("a grouping key cannot be stored: {error}")))?;
            keys.push(KeySpan {
                key: StateKey {
                    group: KeyGroup::new(u32::from(first.group))
                        .ok_or_else(|| internal("no such key group"))?,
                    user: Bytes::copy_from_slice(&first.user),
                    row: Bytes::from(row),
                },
                rows: from - start..self.next - start,
            });
        }
        if keys.is_empty() {
            return Ok(None);
        }
        let mut chunks = Vec::new();
        let mut seen = HashSet::new();
        for entries in self.entries[start..self.next].chunks(CHUNK_ROWS) {
            let chunk = self.chunk(entries)?;
            let bytes = new_buffer_bytes_beside(&chunk, &self.held, &mut seen);
            memory.try_grow(bytes)?;
            self.call_charged += bytes;
            chunks.push(chunk);
        }
        Ok(Some(KeyRows { chunks, keys }))
    }

    /// The rows of `entries` as one batch, made from the batches they are in and no others.
    fn chunk(&self, entries: &[Entry]) -> Result<RecordBatch> {
        let mut batches = Vec::new();
        let mut places = HashMap::new();
        let mut rows = Vec::with_capacity(entries.len());
        for entry in entries {
            let place = *places.entry(entry.batch).or_insert_with(|| {
                batches.push(&self.batches[entry.batch]);
                batches.len() - 1
            });
            rows.push((place, entry.row));
        }
        interleave_record_batch(&batches, &rows)
            .map_err(|error| internal(format!("rows cannot be grouped: {error}")))
    }
}

/// The bytes of the buffers of `batch` that are not in `seen`, which gets them.
fn new_buffer_bytes(batch: &RecordBatch, seen: &mut HashSet<usize>) -> usize {
    new_buffer_bytes_beside(batch, &HashSet::new(), seen)
}

/// The bytes of the buffers of `batch` that are neither in `held` nor in `seen`; `seen` gets them.
fn new_buffer_bytes_beside(
    batch: &RecordBatch,
    held: &HashSet<usize>,
    seen: &mut HashSet<usize>,
) -> usize {
    let mut bytes = 0;
    let mut open: Vec<ArrayData> = batch
        .columns()
        .iter()
        .map(|column| column.to_data())
        .collect();
    while let Some(data) = open.pop() {
        let nulls = data.nulls().map(arrow_buffer::NullBuffer::buffer);
        for buffer in data.buffers().iter().chain(nulls) {
            let at = buffer.data_ptr().as_ptr() as usize;
            if !held.contains(&at) && seen.insert(at) {
                bytes += buffer.capacity();
            }
        }
        open.extend(data.child_data().iter().cloned());
    }
    bytes
}

fn key_columns(data: &RecordBatch, ordinals: &[usize]) -> Vec<ArrayRef> {
    let columns = ordinals.iter().map(|at| Arc::clone(data.column(*at)));
    columns.collect()
}

/// Where the barrier of an epoch is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    InitialState,
    Data,
    Expired,
    Complete,
    Commit,
}

/// The local state of one task.
struct Task {
    server: KeyedStateServer,
    /// Taken at the first epoch.
    caller: Option<Box<dyn ProcessorCaller>>,
    encoder: NormKeyEncoder,
    input: Buffer,
    initial: Buffer,
    /// Whether the rows of the initial state are used: only in the first epoch of a new query.
    takes_initial: bool,
    epoch: Option<Arc<EpochContext>>,
    phase: Phase,
    sorted: Option<Sorted>,
    firing: Option<Firing>,
    /// While a call runs: the timers it handles.
    running: Option<Vec<ExpiredKey>>,
}

impl Task {
    fn of(local: &mut LocalState) -> Result<&mut Self> {
        local
            .downcast_mut()
            .ok_or_else(|| internal("a stateful operator got the state of another operator"))
    }

    fn start_epoch(&mut self, epoch: &Arc<EpochContext>) {
        // Spark's times are whole milliseconds, and 0 stands for no watermark.
        let ms = |us: i64| us.div_euclid(1_000).max(0);
        self.server.epoch = epoch.epoch.0;
        self.server.batch_ms = ms(epoch.batch_timestamp_us);
        self.server.watermark_ms = ms(epoch.watermark.for_eviction_us);
        self.server.handle_state = HandleState::Initialized;
        self.epoch = Some(Arc::clone(epoch));
    }
}

/// The state variables of a task of a [`StatefulOperator`]: those `init` defined and those only its restored state
/// has.
///
/// # Errors
/// `INTERNAL_ERROR` for the state of another operator.
pub fn state_definitions(local: &mut LocalState) -> Result<Vec<VariableDefinition>> {
    Ok(Task::of(local)?.server.definitions())
}

/// How many state values of a task expired and were removed since it started: Spark's
/// `numValuesRemovedDueToTTLExpiry`, summed over the epochs.
///
/// # Errors
/// `INTERNAL_ERROR` for the state of another operator.
pub fn expired_values(local: &mut LocalState) -> Result<u64> {
    Ok(Task::of(local)?.server.expiries.removed)
}

/// The next time in milliseconds at which a timer or timeout of a task may be due, for epochs without data.
///
/// # Errors
/// `INTERNAL_ERROR` for the state of another operator.
pub fn next_due_ms(local: &mut LocalState) -> Result<Option<i64>> {
    Ok(Task::of(local)?.server.next_due_ms())
}

impl StreamStateOp for StatefulOperator {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.spec.processor.output_schema)
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async move { Ok(Box::new(self.open(ctx).await?) as LocalState) })
    }

    fn prefetch<'a>(
        &'a self,
        _input: u32,
        _batch: &'a Batch,
        _budget: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        // `process` only buffers: the state is read at the barrier, key by key.
        Box::pin(async { Ok(PrefetchStep::Ready) })
    }

    fn process(&self, input: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let task = Task::of(local)?;
        let Some(epoch) = &task.epoch else {
            return Err(internal("a stateful operator got rows before an epoch"));
        };
        if !batch.is_unweighted() {
            return Err(internal("a stateful operator got weighted rows"));
        }
        let data = batch.data();
        let (buffer, data) = if input == INITIAL_STATE {
            if !task.takes_initial {
                return Ok(OperatorOutput::NeedMoreInput(None));
            }
            (&mut task.initial, data.clone())
        } else {
            let late_us = epoch.watermark.for_late_events_us;
            let drops = self.spec.processor.kind.drops_late_rows();
            let event_time = self.spec.event_time.filter(|_| drops);
            (&mut task.input, on_time(data, event_time, late_us)?)
        };
        if data.num_rows() > 0 {
            let bytes = data.get_array_memory_size();
            if task.server.store.memory().try_grow(bytes).is_err() {
                return Ok(OperatorOutput::NeedMemory { bytes });
            }
            buffer.charged += bytes;
            buffer.batches.push(data);
        }
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async move {
            let task = Task::of(local)?;
            let frame = match trigger {
                EmitTrigger::EpochStart(epoch) => {
                    self.start_caller(task).await?;
                    task.start_epoch(epoch);
                    return Ok(EmitStep::Done(None));
                }
                EmitTrigger::Watermark(_) | EmitTrigger::ProcessingTime { .. } => {
                    return Ok(EmitStep::Done(None));
                }
                EmitTrigger::Barrier(frame) => frame,
            };
            if task.epoch.as_ref().map(|epoch| epoch.epoch) != Some(frame.epoch) {
                return Err(internal(format!(
                    "a stateful operator got the barrier of {:?} in another epoch",
                    frame.epoch
                )));
            }
            if let Some(rows) = self.barrier(task).await? {
                return Ok(EmitStep::Batch(rows));
            }
            // After the timers, as in Spark, and before the commit, so that the epoch's writes and the removal of what
            // expired are one change of the state.
            task.server.sweep_expired().await?;
            let snapshots = match frame.kind {
                BarrierKind::EpochOnly => None,
                BarrierKind::Checkpoint => Some(vec![task.server.store.commit(frame.epoch).await?]),
            };
            task.takes_initial = false;
            task.phase = Phase::InitialState;
            task.epoch = None;
            Ok(EmitStep::Done(snapshots))
        })
    }

    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }

    fn may_expire_state(&self) -> bool {
        // Whether a variable has a time to live is known only when the user's `init` has run.
        match self.spec.processor.kind {
            ProcessorKind::TransformWithState(TimeMode::ProcessingTime) => true,
            ProcessorKind::TransformWithState(TimeMode::EventTime) => {
                self.spec.processor.event_time_ttl
            }
            _ => false,
        }
    }

    fn no_data_epoch(&self) -> NoDataEpoch {
        match self.spec.processor.kind {
            ProcessorKind::GroupState(GroupStateTimeout::None) => NoDataEpoch::Never,
            // Spark runs one for `TimeMode.None` too, although no timer can be due.
            ProcessorKind::TransformWithState(TimeMode::None | TimeMode::EventTime)
            | ProcessorKind::GroupState(GroupStateTimeout::EventTime) => {
                NoDataEpoch::OnWatermarkAdvance
            }
            ProcessorKind::TransformWithState(TimeMode::ProcessingTime)
            | ProcessorKind::GroupState(GroupStateTimeout::ProcessingTime) => NoDataEpoch::Always,
        }
    }
}

/// The rows of `data` that are not late: event time after the watermark, or none.
fn on_time(data: &RecordBatch, event_time: Option<usize>, late_us: i64) -> Result<RecordBatch> {
    let Some(at) = event_time.filter(|_| late_us != i64::MIN) else {
        return Ok(data.clone());
    };
    let times = data
        .column(at)
        .as_primitive_opt::<TimestampMicrosecondType>()
        .ok_or_else(|| internal("the event time is not a timestamp in microseconds"))?;
    let keep: BooleanArray = times
        .iter()
        .map(|time| Some(time.is_none_or(|time| time > late_us)))
        .collect();
    filter_record_batch(data, &keep)
        .map_err(|error| internal(format!("late rows cannot be dropped: {error}")))
}
