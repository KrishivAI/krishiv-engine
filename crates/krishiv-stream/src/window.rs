// SPDX-License-Identifier: Apache-2.0

//! Window functions over a stream (design T034, D5): each input row with one value per function, over the partitions
//! of the rows that arrived.
//!
//! The values come from `krishiv-exec`'s [`Window`], which gets a partition's rows from state in order, so every
//! function and frame gives what a batch query gives. Rows that tie are ordered by their own bytes: the result depends
//! on the rows that arrived, not on their order.
//!
//! State is one table (`entry`). A partition's keys share a prefix (the key group, the partition's event time when it
//! has one, the partition columns) and go on with the row's order key and the row itself, so a scan of the prefix reads
//! the partition in order.
//! - Changelog output: a barrier computes every partition the epoch changed again, whole, and compares each row's values
//!   with those it sent before, which are in state next to the row. Only rows whose values changed are sent.
//! - Append output: a partition is computed once, when the watermark closes it. Its state holds the rows only.
//! - A partition whose event time the watermark reached is closed: its state goes, and rows that come later are dropped
//!   and counted. Without an event time every row stays in state.
//!
//! Writes stay in an overlay until a checkpoint, as in the other stateful operators. At a barrier the output is made
//! in steps, each of a bounded number of bytes; what a partition needs beyond that is the exec window's to hold, and to
//! spill when it has a scope.

mod entry;
pub mod lower;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, BinaryArray, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Fields, Schema, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_common::error::{CannotLoadStateStoreUncategorized, InternalError, KrishivError};
use krishiv_exec::aggregate::{AggregateFunction, MomentRules};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::rows::norm_key::{
    NormKeyEncoder, check_state_key_len, prefix_successor, state_name,
};
use krishiv_exec::rows::row_value::{decode_rows, encode_row};
use krishiv_exec::window::{Window, WindowFunction, WindowFunctionPlan, WindowPlan};
use krishiv_exec::{
    FlushOutput, LocalState, Operator, OperatorOutput, Result, SortKey, TaskContext,
};
use krishiv_kernels::datetime::ZoneRef;
use krishiv_memory::{Reservation, SpillScope};
use krishiv_state::key::{encode_key, encode_window_key};
use krishiv_state::{KeyGroup, KeyRef, StateBackend, StateHandle, StateOperatorId};
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, WatermarkView};

use self::entry::{Entry, KEY_ROW, Stored, TAG_ROW, encode_result, result_copy, result_key};
use crate::columns::{event_times, key_column};
use crate::context::StreamTaskContext;
use crate::dedup::{DedupKeyPart, DedupTime};
use crate::ivm_state::{taken_back, unreadable};
use crate::join::layout::NULL_TIME;
use crate::join::overlay::{Overlay, Span};
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, StatePlace, open_state};
use crate::topn::order_key::OrderKeyEncoder;

/// The state table's base name.
pub(crate) const STATE_NAME: &str = "window_rows";
/// Reads see the last committed state.
const LAST_COMMIT: EpochId = EpochId(u64::MAX);
/// Bytes a scan reads first; every later read doubles, up to [`STEP_BYTES`].
const FIRST_READ_BYTES: usize = 64 << 10;
/// The least a scan reads at a time when memory is short.
const LEAST_READ_BYTES: usize = 4 << 10;
/// Bytes of state one call of `emit` reads before it yields, and of rows held before a batch goes out.
const STEP_BYTES: usize = 1 << 20;
/// What a scan of nothing counts as, so that thousands of empty scans yield too.
const SCAN_BYTES: usize = 256;
/// Rows of an output batch at most.
const OUTPUT_ROWS: usize = 8_192;
/// Buffered deletes are flushed at this size.
const FLUSH_BYTES: usize = 8 << 20;
/// What one held row or prefix costs beyond its bytes.
const HELD_OVERHEAD: usize = 64;
/// The columns a changelog feed has after the input's, which bring a row's place in state through the exec window: its
/// key, which of its copies it is, and the values sent for it before.
const HIDDEN: usize = 3;

/// What a barrier emits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowOutput {
    /// What changed since the last barrier, as weighted rows. A partition that closes is not retracted.
    Changelog,
    /// A partition's rows once, when the watermark closes it. Needs an event time.
    Append,
}

/// What a [`StreamWindow`] is made from.
#[derive(Debug, Clone)]
pub struct StreamWindowSpec {
    /// The operator's id in the checkpoint.
    pub operator: StateOperatorId,
    /// The input's schema. The output has a column per function after it.
    pub schema: SchemaRef,
    /// The partition columns. None: one partition.
    pub partition_by: Vec<DedupKeyPart>,
    /// The order inside a partition.
    pub order_by: Vec<SortKey>,
    /// The functions and their frames, at least one.
    pub functions: Vec<WindowFunctionPlan>,
    /// The query's `spark.sql.ansi.enabled`.
    pub ansi: bool,
    /// The query's time zone.
    pub zone: ZoneRef,
    /// The query's rules for the moment aggregates.
    pub moments: MomentRules,
    /// Where a partition that does not fit in memory goes while it is computed.
    pub spill: Option<SpillScope>,
    /// The input may take rows back (weights below zero).
    pub retracts: bool,
    /// The partition column whose event time closes a partition.
    pub time: Option<DedupTime>,
    /// What a barrier emits.
    pub output: WindowOutput,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The place of the state in the operator's instance.
    pub layout: OperatorLayout,
    /// The snapshots to start from; empty for a new query.
    pub restore: Option<RestoreFrom>,
}

/// The window operator.
#[derive(Debug)]
pub struct StreamWindow {
    spec: StreamWindowSpec,
    partition: NormKeyEncoder,
    order: OrderKeyEncoder,
    /// Where the operator's rows are in its state.
    place: StatePlace,
    window: Window,
    /// The exec window's input: the operator's, and in a changelog the [`HIDDEN`] columns.
    feed_schema: SchemaRef,
    output: SchemaRef,
    /// The functions' columns.
    results: Fields,
}

/// The rows of one batch, combined with what the state holds of them.
#[derive(Debug)]
struct Cursor {
    entries: Vec<(Bytes, Entry)>,
    /// The entries that had copies below zero before this batch.
    were_negative: usize,
    late: u64,
}

/// How far a barrier's output has come.
struct Emission {
    phase: Phase,
    walk: Option<Walk>,
    /// The watermark partitions close at.
    evict_us: i64,
    /// The exec window's state.
    local: LocalState,
    /// Rows the exec window has not taken yet.
    feed: Option<Batch>,
    /// Rows it gave that are not sent yet.
    made: Option<RecordBatch>,
    end: End,
}

#[derive(Debug, Clone, Copy)]
enum Phase {
    /// The partitions the epoch changed.
    Touched,
    /// The partitions that close, from this key group on.
    Closing(u32),
    Over,
}

/// What is left of the exec window's run after its last row.
#[derive(Debug, Clone, Copy)]
enum End {
    Finish,
    Input,
    Flush,
    Over,
}

/// A scan of one partition, or of the partitions of a key group that close.
#[derive(Debug)]
struct Walk {
    /// The first key not read yet, or `None` when all are.
    from: Option<Bytes>,
    to: Bytes,
    /// The bytes the next step may take.
    budget: usize,
    /// The entries read and not used yet.
    entries: VecDeque<(Bytes, Bytes)>,
    current: Option<Current>,
}

/// The row a scan is at.
#[derive(Debug)]
struct Current {
    /// The row's key without its last byte.
    base: Bytes,
    /// Where the row's bytes start in `base`.
    row: usize,
    copies: i64,
    /// The first copy that is not in a feed yet.
    at: i64,
}

/// Rows on their way to the exec window, and what the scan found to undo.
#[derive(Debug, Default)]
struct Feed {
    /// The key without its last byte, the start of the row in it, the copy, and the values sent for it.
    rows: Vec<(Bytes, usize, i64, Option<Bytes>)>,
    /// Entries of rows that are gone.
    gone: Vec<Bytes>,
    /// Rows to take back.
    unsent: Vec<Unsent>,
    cost: usize,
    limit: usize,
}

/// A row to send: its bytes, those of the functions' values, its weight.
type Unsent = (Bytes, Bytes, i64);

/// How a step of the barrier's output ended.
enum Step {
    Read(usize),
    /// The bytes the step needs.
    NeedMemory(usize),
    Batch(Batch),
    Over,
}

#[derive(Debug, Default)]
struct WindowCounters {
    /// Rows dropped because their partition was closed.
    late: u64,
}

struct WindowTask {
    groups: Range<u32>,
    handle: Box<dyn StateHandle>,
    released: ReleasedThrough,
    overlay: Overlay,
    memory: Reservation,
    epoch: Option<EpochId>,
    watermark: WatermarkView,
    /// Partitions at or below this time are closed.
    closed_us: i64,
    /// Closed partitions at or below this time are deleted in the backend.
    deleted_us: i64,
    cursor: Option<Cursor>,
    /// The prefixes of the partitions the epoch changed.
    touched: BTreeSet<Bytes>,
    touched_bytes: usize,
    /// Entries with copies below zero.
    negative: usize,
    emission: Option<Emission>,
    /// Rows to send.
    unsent: VecDeque<Unsent>,
    unsent_bytes: usize,
    counters: WindowCounters,
    /// What the scan read and the exec window did not get yet.
    walk_bytes: usize,
    feed_bytes: usize,
    exec: Arc<TaskContext>,
}

pub(super) fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

pub(super) fn corrupt(message: impl Into<String>) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(message))
}

fn task_of(local: &mut LocalState) -> Result<&mut WindowTask> {
    local
        .downcast_mut::<WindowTask>()
        .ok_or_else(|| internal("a stream window got the local state of another operator"))
}

fn length(len: usize) -> Result<u32> {
    u32::try_from(len).map_err(|_| internal("a key of a stream window is over 4 GiB"))
}

/// The first key after every key that starts with `prefix`.
fn after(prefix: &[u8]) -> Result<Bytes> {
    prefix_successor(prefix)
        .map(Bytes::from)
        .ok_or_else(|| internal("a partition of a stream window has no key after it"))
}

fn key_group(group: u32) -> Result<KeyGroup> {
    KeyGroup::new(group).ok_or_else(|| internal(format!("{group} is not a key group")))
}

impl WindowTask {
    fn settle_memory(&mut self) {
        let held = self.overlay.held_bytes()
            + self.touched_bytes
            + self.unsent_bytes
            + self.walk_bytes
            + self.feed_bytes;
        self.memory.shrink(self.memory.size().saturating_sub(held));
    }

    /// Drops the closed partitions from the overlay.
    fn forget_closed(&mut self, place: StatePlace) -> Result<()> {
        for group in self.groups.clone() {
            let (from, to) = place.expired(key_group(group)?, self.closed_us);
            self.overlay.forget_range(&from, &to);
        }
        Ok(())
    }

    /// Deletes the closed partitions from the backend.
    async fn delete_closed(&mut self, place: StatePlace) -> Result<()> {
        for group in self.groups.clone() {
            let (from, to) = place.expired(key_group(group)?, self.closed_us);
            self.handle.delete_range(KeyRef(&from), KeyRef(&to));
            if self.handle.buffered_bytes() >= FLUSH_BYTES {
                self.handle.flush().await?;
            }
        }
        Ok(())
    }
}

/// Every input column that a window function reads, its filter first.
pub(crate) fn columns_read(f: &WindowFunctionPlan) -> Vec<usize> {
    let mut columns: Vec<usize> = f.filter.into_iter().collect();
    match &f.function {
        WindowFunction::Aggregate(a) => columns.extend(a.args.iter().copied().chain(a.mask)),
        WindowFunction::Offset { input, default, .. } => {
            columns.extend(std::iter::once(*input).chain(*default));
        }
        WindowFunction::NthValue { input, .. } => columns.push(*input),
        WindowFunction::CounterDiff {
            counter,
            start_time,
            ..
        } => columns.extend(std::iter::once(*counter).chain(*start_time)),
        WindowFunction::RowNumber
        | WindowFunction::Rank
        | WindowFunction::DenseRank
        | WindowFunction::PercentRank
        | WindowFunction::CumeDist
        | WindowFunction::Ntile(_) => {}
    }
    columns
}

/// The encoders of the partition and of the order columns.
fn encoders(
    partition_by: &[DedupKeyPart],
    order_by: &[SortKey],
    schema: &Schema,
) -> Result<(NormKeyEncoder, OrderKeyEncoder)> {
    let types: Vec<DataType> = partition_by.iter().map(|p| p.data_type.clone()).collect();
    let partition = NormKeyEncoder::new(&types)?;
    let fields = schema.fields();
    let types = order_by
        .iter()
        .map(|key| {
            let field = fields.get(key.column).ok_or_else(|| {
                internal(format!(
                    "a stream window is ordered by column {} of {}",
                    key.column,
                    fields.len()
                ))
            })?;
            DataType::from_arrow_field(field)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((partition, OrderKeyEncoder::new(order_by, &types)?))
}

fn name_of(partition: &NormKeyEncoder, order: &OrderKeyEncoder) -> String {
    state_name(STATE_NAME, partition.collated() || order.collated())
}

impl StreamWindow {
    /// The operator of `spec`.
    ///
    /// # Errors
    ///
    /// `INTERNAL_ERROR` for a spec no plan should give: no function, an aggregate UDF, append output without an event time, an event time
    /// that is not a partition column, a column that does not exist. An order or partition type that has no key
    /// encoding. A function or frame [`Window::with_zone`] refuses.
    pub fn new(spec: StreamWindowSpec) -> Result<Self> {
        if spec.functions.is_empty() {
            return Err(internal("a stream window needs a function"));
        }
        // Their state is Python's: a barrier could not run them in steps.
        if spec.functions.iter().any(|f| {
            matches!(&f.function, WindowFunction::Aggregate(a) if matches!(a.function, AggregateFunction::Udf(_)))
        }) {
            return Err(internal("a stream window cannot run an aggregate UDF"));
        }
        if spec.output == WindowOutput::Append && spec.time.is_none() {
            return Err(internal(
                "a stream window in append mode needs a partition column with a watermark",
            ));
        }
        let fields = spec.schema.fields();
        if let Some(time) = &spec.time
            && !spec.partition_by.iter().any(|p| p.ordinal == time.ordinal)
        {
            return Err(internal(
                "the event time of a stream window is not a partition column",
            ));
        }
        // The function runs over whole columns, so a key cannot select a part of one.
        let lacks = |ordinal, part| {
            !spec
                .partition_by
                .iter()
                .any(|p| p.ordinal == ordinal && p.field.is_none_or(|f| f == part))
        };
        if spec
            .partition_by
            .iter()
            .any(|p| p.field.is_some() && (lacks(p.ordinal, 0) || lacks(p.ordinal, 1)))
        {
            return Err(internal(
                "a stream window partitioned by a part of a window column",
            ));
        }
        if let Some(part) = spec.partition_by.iter().find(|p| p.ordinal >= fields.len()) {
            return Err(internal(format!(
                "a stream window is partitioned by column {} of {}",
                part.ordinal,
                fields.len()
            )));
        }
        // Checked against the input, before the hidden columns widen it.
        let read = spec.functions.iter().flat_map(columns_read);
        if let Some(column) = read.into_iter().find(|&c| c >= fields.len()) {
            return Err(internal(format!(
                "a stream window function reads column {column} of {}",
                fields.len()
            )));
        }
        let (partition, order) = encoders(&spec.partition_by, &spec.order_by, &spec.schema)?;
        let place = spec.layout.place(&name_of(&partition, &order))?;

        let width = fields.len();
        let mut feed = fields.iter().cloned().collect::<Vec<_>>();
        if spec.output == WindowOutput::Changelog {
            let binary = arrow_schema::DataType::Binary;
            feed.push(Arc::new(Field::new("key", binary.clone(), false)));
            let int64 = arrow_schema::DataType::Int64;
            feed.push(Arc::new(Field::new("copy", int64, false)));
            feed.push(Arc::new(Field::new("sent", binary, true)));
        }
        let hidden = feed.len() - width;
        let feed_schema = Arc::new(Schema::new_with_metadata(
            feed,
            spec.schema.metadata().clone(),
        ));
        let mut ordinals = Vec::new();
        for part in &spec.partition_by {
            if !ordinals.contains(&part.ordinal) {
                ordinals.push(part.ordinal);
            }
        }
        let plan = WindowPlan {
            partition_by: ordinals,
            order_by: spec.order_by.clone(),
            functions: spec.functions.clone(),
        };
        let window = Window::with_zone(
            Arc::clone(&feed_schema),
            plan,
            spec.ansi,
            spec.zone.clone(),
            spec.spill.clone(),
        )?
        .with_moments(spec.moments)?;
        let made = window.schema();
        let results = made
            .fields()
            .iter()
            .skip(width + hidden)
            .cloned()
            .collect::<Fields>();
        let all = made.fields().iter().take(width).chain(results.iter());
        let output = Arc::new(Schema::new_with_metadata(
            all.cloned().collect::<Fields>(),
            made.metadata().clone(),
        ));
        Ok(Self {
            spec,
            partition,
            order,
            place,
            window,
            feed_schema,
            output,
            results,
        })
    }

    /// The name of the operator's state, which its layout must place.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for an order column that does not exist; an order or partition type that has no key encoding.
    pub fn state_name(
        partition_by: &[DedupKeyPart],
        order_by: &[SortKey],
        schema: &Schema,
    ) -> Result<String> {
        let (partition, order) = encoders(partition_by, order_by, schema)?;
        Ok(name_of(&partition, &order))
    }

    /// `error` of the entry stored under `key`, as this operator reports it.
    fn unreadable(&self, key: &[u8], error: KrishivError) -> KrishivError {
        let closes = self.spec.time.is_some();
        unreadable(
            self.spec.operator,
            &name_of(&self.partition, &self.order),
            closes,
            key,
            error,
        )
    }

    /// Stored rows as columns.
    fn decode(&self, fields: &Fields, rows: &[&[u8]]) -> Result<Vec<ArrayRef>> {
        decode_rows(fields, rows).map_err(|e| {
            let error = corrupt(format!("a stored row is unreadable: {e}"));
            self.unreadable(&[], error)
        })
    }

    /// Partitions close, so rows can be late.
    fn closes(&self) -> bool {
        self.spec.time.is_some()
    }

    /// The barrier has work for the partitions the epoch changed.
    fn tracks_partitions(&self) -> bool {
        self.spec.output == WindowOutput::Changelog
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<WindowTask> {
        let spec = &self.spec;
        let groups = ctx.key_groups.clone();
        let backend = spec.backend.as_ref();
        let handle = open_state(
            backend,
            ctx,
            spec.operator,
            &spec.layout,
            spec.restore.as_ref(),
        )
        .await?;
        Ok(WindowTask {
            groups,
            handle,
            released: ctx.released.clone(),
            overlay: Overlay::default(),
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
            closed_us: i64::MIN,
            deleted_us: i64::MIN,
            cursor: None,
            touched: BTreeSet::new(),
            touched_bytes: 0,
            negative: 0,
            emission: None,
            unsent: VecDeque::new(),
            unsent_bytes: 0,
            counters: WindowCounters::default(),
            walk_bytes: 0,
            feed_bytes: 0,
            exec: Arc::clone(&ctx.exec),
        })
    }

    /// The batch's rows by state key, each with the sum of its weights as `copies`, and how many rows are late.
    fn changes(&self, batch: &Batch, task: &WindowTask) -> Result<(BTreeMap<Bytes, Entry>, u64)> {
        let data = batch.data();
        let num_rows = data.num_rows();
        let columns = self
            .spec
            .partition_by
            .iter()
            .map(|p| key_column(data, p.ordinal, p.field))
            .collect::<Result<Vec<ArrayRef>>>()?;
        let partitions = self.partition.encode(&columns, num_rows)?;
        let groups = self.partition.key_groups(&columns, num_rows)?;
        let columns = self
            .spec
            .order_by
            .iter()
            .map(|k| Arc::clone(data.column(k.column)))
            .collect::<Vec<ArrayRef>>();
        let orders = self.order.encode(&columns, num_rows)?;
        let times = match &self.spec.time {
            Some(time) => Some(event_times(data, time.ordinal, time.window)?),
            None => None,
        };
        let late_us = task.watermark.for_late_events_us.max(task.closed_us);

        let mut changes = BTreeMap::<Bytes, Entry>::new();
        let mut late = 0;
        for (row, ((partition, order), group)) in
            partitions.iter().zip(&orders).zip(&groups).enumerate()
        {
            let weight = match batch.weights() {
                Weights::Const(weight) => *weight,
                Weights::Column(weights) => weights.value(row),
            };
            if weight == 0 {
                continue;
            }
            if weight < 0 && !self.spec.retracts {
                return Err(internal(
                    "a stream window over an insert-only input got a retraction",
                ));
            }
            let time = times.as_ref().map(|t| t.get(row).copied().flatten());
            if self.closes() && time.flatten().is_some_and(|us| us <= late_us) {
                late += 1;
                continue;
            }
            let group = KeyGroup::new(u32::from(*group))
                .filter(|_| task.groups.contains(&u32::from(*group)))
                .ok_or_else(|| {
                    internal(format!("a row of key group {group} reached the wrong task"))
                })?;
            let prefix = match time {
                Some(us) => {
                    encode_window_key(group, self.place.slot, us.unwrap_or(NULL_TIME), partition)
                }
                None => encode_key(group, self.place.slot, partition),
            };
            let entry = Entry {
                partition: length(prefix.len())?,
                order: length(order.len())?,
                copies: weight,
            };
            let mut key = Vec::with_capacity(prefix.len() + 1 + order.len() + 64);
            key.extend_from_slice(&prefix);
            key.push(TAG_ROW);
            key.extend_from_slice(order);
            encode_row(data.columns(), row, &mut key)
                .map_err(|e| internal(format!("a row of a stream window has no encoding: {e}")))?;
            key.push(KEY_ROW);
            check_state_key_len(
                key.len(),
                self.spec.operator.0,
                &name_of(&self.partition, &self.order),
            )?;
            match changes.entry(Bytes::from(key)) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(entry);
                }
                std::collections::btree_map::Entry::Occupied(mut slot) => {
                    let held = slot.get_mut();
                    held.copies = add(held.copies, weight)?;
                }
            }
        }
        changes.retain(|_, entry| entry.copies != 0);
        Ok((changes, late))
    }

    async fn look_up(&self, batch: &Batch, task: &mut WindowTask) -> Result<()> {
        task.cursor = None;
        if task.epoch.is_none() {
            return Err(internal("a stream window got a batch before an epoch"));
        }
        if batch.data().num_columns() != self.spec.schema.fields().len() {
            return Err(internal(format!(
                "a stream window of {} columns got a batch of {}",
                self.spec.schema.fields().len(),
                batch.data().num_columns()
            )));
        }
        let (changes, late) = self.changes(batch, task)?;
        let mut cursor = Cursor {
            entries: changes.into_iter().collect(),
            were_negative: 0,
            late,
        };
        let mut unknown = Vec::new();
        for (index, (key, entry)) in cursor.entries.iter_mut().enumerate() {
            match task.overlay.get(key) {
                Some(Some(value)) => {
                    cursor.were_negative +=
                        combine(self.place, entry, value).map_err(|e| self.unreadable(key, e))?;
                }
                Some(None) => {}
                None => unknown.push(index),
            }
        }
        let keys = unknown
            .iter()
            .filter_map(|i| cursor.entries.get(*i))
            .map(|(key, _)| KeyRef(key))
            .collect::<Vec<_>>();
        if !keys.is_empty() {
            let read = task.handle.multi_get(&keys, LAST_COMMIT);
            let values = read.await?;
            for (index, value) in unknown.into_iter().zip(values) {
                if let (Some((key, entry)), Some(value)) = (cursor.entries.get_mut(index), value) {
                    cursor.were_negative +=
                        combine(self.place, entry, &value).map_err(|e| self.unreadable(key, e))?;
                }
            }
        }
        task.cursor = Some(cursor);
        Ok(())
    }

    /// Stores the rows [`Self::look_up`] prepared.
    fn store(&self, task: &mut WindowTask) -> Result<OperatorOutput> {
        let Some(cursor) = task.cursor.take() else {
            return Err(internal("a stream window got a batch it did not look up"));
        };
        let mut bytes = 0;
        let mut touched = Vec::<Bytes>::new();
        for (key, entry) in &cursor.entries {
            bytes += Overlay::entry_bytes(key, &entry.encode(self.place));
            if self.tracks_partitions() {
                let prefix = key.slice(..entry.partition as usize);
                // The entries are in key order, so a partition's come together.
                if touched.last() != Some(&prefix) && !task.touched.contains(&prefix) {
                    touched.push(prefix);
                }
            }
        }
        // A copy: a slice would keep the whole row's key.
        let touched = touched
            .iter()
            .map(|p| Bytes::copy_from_slice(p))
            .collect::<Vec<_>>();
        let touched_bytes: usize = touched.iter().map(|p| p.len() + HELD_OVERHEAD).sum();
        bytes += touched_bytes;
        if task.memory.try_grow(bytes).is_err() {
            task.cursor = Some(cursor);
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        task.touched_bytes += touched_bytes;
        task.touched.extend(touched);
        task.counters.late += cursor.late;
        task.negative = task.negative.saturating_sub(cursor.were_negative);
        for (key, entry) in cursor.entries {
            task.negative += usize::from(entry.copies < 0);
            // In a changelog the barrier still has to take back what it sent for the row.
            if entry.copies == 0 && !self.tracks_partitions() {
                task.overlay.delete(key);
            } else {
                task.overlay.put(key, entry.encode(self.place));
            }
        }
        task.settle_memory();
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    /// The next scan of the barrier's output, or `None` when all are done.
    fn next_walk(&self, emission: &mut Emission, task: &mut WindowTask) -> Result<Option<Walk>> {
        loop {
            let (from, to) = match emission.phase {
                Phase::Touched => {
                    let Some(prefix) = task.touched.pop_first() else {
                        let closing = self.spec.output == WindowOutput::Append
                            && emission.evict_us > task.closed_us;
                        emission.phase = if closing {
                            Phase::Closing(task.groups.start)
                        } else {
                            Phase::Over
                        };
                        continue;
                    };
                    task.touched_bytes -= prefix.len() + HELD_OVERHEAD;
                    let to = after(&prefix)?;
                    (prefix, to)
                }
                Phase::Closing(group) if group >= task.groups.end => {
                    emission.phase = Phase::Over;
                    continue;
                }
                Phase::Closing(group) => {
                    emission.phase = Phase::Closing(group + 1);
                    let group = key_group(group)?;
                    let from = if task.closed_us == i64::MIN {
                        self.place.expired(group, emission.evict_us).0
                    } else {
                        self.place.expired(group, task.closed_us).1
                    };
                    (from, self.place.expired(group, emission.evict_us).1)
                }
                Phase::Over => return Ok(None),
            };
            return Ok(Some(Walk {
                from: Some(from),
                to,
                budget: FIRST_READ_BYTES,
                entries: VecDeque::new(),
                current: None,
            }));
        }
    }

    /// Does the next piece of the barrier's work, or changes nothing when there is no memory for it.
    async fn step(&self, task: &mut WindowTask) -> Result<Step> {
        let Some(mut emission) = task.emission.take() else {
            return Ok(Step::Over);
        };
        let step = self.advance(&mut emission, task).await;
        task.emission = Some(emission);
        task.settle_memory();
        step
    }

    async fn advance(&self, emission: &mut Emission, task: &mut WindowTask) -> Result<Step> {
        if let Some(made) = emission.made.take() {
            if self.spec.output == WindowOutput::Append {
                return Ok(Step::Batch(Batch::new(made)));
            }
            return self.compare(&made, emission, task);
        }
        if let Some(feed) = &emission.feed {
            let bytes = task.feed_bytes;
            match self.window.execute(feed, &mut emission.local)? {
                OperatorOutput::HaveMoreOutput(made) => emission.made = Some(made.data().clone()),
                OperatorOutput::NeedMoreInput(made) => {
                    emission.made = made.map(|b| b.data().clone());
                    emission.feed = None;
                    task.feed_bytes = 0;
                }
                OperatorOutput::NeedMemory { bytes } => {
                    return self.spill_window(emission, bytes, &task.exec).await;
                }
                OperatorOutput::Finished(_) => {
                    return Err(internal("the window of a stream window stopped early"));
                }
            }
            return Ok(Step::Read(bytes.max(SCAN_BYTES)));
        }
        if emission.walk.is_none() {
            emission.walk = self.next_walk(emission, task)?;
        }
        if let Some(walk) = &mut emission.walk {
            if walk.entries.is_empty()
                && let Some(from) = walk.from.clone()
            {
                return Self::read(walk, &from, task).await;
            }
            let Some((feed, over)) = self.take_rows(walk, task)? else {
                let needed = walk.budget;
                return Ok(shrink_budget(walk, needed));
            };
            if over {
                emission.walk = None;
            }
            let bytes = feed.cost.max(SCAN_BYTES);
            emission.feed = self.apply(feed, task).await?;
            return Ok(Step::Read(bytes));
        }
        self.end(emission, &task.exec).await
    }

    /// Ends the exec window's run, a step at a time.
    async fn end(&self, emission: &mut Emission, exec: &TaskContext) -> Result<Step> {
        match emission.end {
            End::Finish => match self.window.finish(&mut emission.local)? {
                Some(made) => emission.made = Some(made.data().clone()),
                None if self.window.needs_flush() => emission.end = End::Input,
                None => emission.end = End::Over,
            },
            End::Input => {
                self.window.end_input(&mut emission.local, exec).await?;
                emission.end = End::Flush;
            }
            End::Flush => match self.window.flush(&mut emission.local, exec).await? {
                FlushOutput::Batch(made) => emission.made = Some(made.data().clone()),
                FlushOutput::Continue => return Ok(Step::Read(FIRST_READ_BYTES)),
                FlushOutput::NeedMemory { bytes } => {
                    return self.spill_window(emission, bytes, exec).await;
                }
                FlushOutput::Done => emission.end = End::Over,
            },
            End::Over => return Ok(Step::Over),
        }
        Ok(Step::Read(SCAN_BYTES))
    }

    /// Makes room for the exec window by spilling its own rows, or asks for `bytes`.
    async fn spill_window(
        &self,
        emission: &mut Emission,
        bytes: usize,
        exec: &TaskContext,
    ) -> Result<Step> {
        let spilled = self.window.spill(&mut emission.local, bytes, exec);
        Ok(if spilled.await? == 0 {
            Step::NeedMemory(bytes)
        } else {
            Step::Read(bytes)
        })
    }

    /// Reads the next entries of a scan.
    async fn read(walk: &mut Walk, from: &Bytes, task: &mut WindowTask) -> Result<Step> {
        let span = Span {
            from,
            to: &walk.to,
            committed_from: from,
        };
        let read = task
            .overlay
            .read(task.handle.as_ref(), LAST_COMMIT, span, walk.budget);
        let chunk = read.await?;
        let held = chunk.entries.iter().map(|(k, v)| held_entry(k, v)).sum();
        if task.memory.try_grow(held).is_err() {
            return Ok(shrink_budget(walk, held));
        }
        task.walk_bytes += held;
        walk.entries.extend(chunk.entries);
        walk.from = chunk.next;
        walk.budget = walk.budget.saturating_mul(2).min(STEP_BYTES);
        Ok(Step::Read(chunk.read.max(SCAN_BYTES)))
    }

    /// Takes rows from a scan for the exec window, and whether the scan is over. `None`, with nothing changed, when
    /// there is no memory for them.
    fn take_rows(&self, walk: &mut Walk, task: &mut WindowTask) -> Result<Option<(Feed, bool)>> {
        // Any one row fits.
        let next = walk.entries.front().map_or(0, |(k, v)| held_entry(k, v));
        let current = walk.current.as_ref().map_or(0, |c| c.base.len());
        let mut feed = Feed {
            limit: walk.budget + 4 * (next + current + HELD_OVERHEAD),
            ..Feed::default()
        };
        if task.memory.try_grow(feed.limit).is_err() {
            return Ok(None);
        }
        let changelog = self.spec.output == WindowOutput::Changelog;
        loop {
            let Some((key, value)) = walk.entries.front() else {
                let over = walk.from.is_none()
                    && walk.current.as_mut().is_none_or(|c| feed.fill(c, c.copies));
                return Ok(Some((feed, over)));
            };
            match Stored::decode(self.place, value).map_err(|e| self.unreadable(key, e))? {
                Stored::Row(entry) => {
                    if let Some(current) = &mut walk.current
                        && !feed.fill(current, current.copies)
                    {
                        break;
                    }
                    if !feed.has_room(key.len() + HELD_OVERHEAD) {
                        break;
                    }
                    let row = entry.partition as usize + 1 + entry.order as usize;
                    if row >= key.len() || key.last() != Some(&KEY_ROW) || entry.copies < 0 {
                        let error = corrupt("an entry of a stream window does not match its key");
                        return Err(self.unreadable(key, error));
                    }
                    if entry.copies == 0 {
                        feed.cost += key.len() + HELD_OVERHEAD;
                        feed.gone.push(key.clone());
                    }
                    walk.current = Some(Current {
                        base: key.slice(..key.len() - 1),
                        row,
                        copies: entry.copies,
                        at: 0,
                    });
                }
                Stored::Result(sent) => {
                    let current = walk.current.as_mut().filter(|_| changelog);
                    let found = current.and_then(|c| Some((result_copy(&c.base, key)?, c)));
                    let Some((copy, current)) = found else {
                        let error = corrupt("a result of a stream window has no row");
                        return Err(self.unreadable(key, error));
                    };
                    if !feed.fill(current, copy.min(current.copies)) {
                        break;
                    }
                    let cost = 2 * key.len() + sent.len() + 2 * HELD_OVERHEAD;
                    if !feed.has_room(cost) {
                        break;
                    }
                    feed.cost += cost;
                    let sent = Bytes::copy_from_slice(sent);
                    if copy < current.copies {
                        let base = current.base.clone();
                        feed.rows.push((base, current.row, copy, Some(sent)));
                        current.at = copy + 1;
                    } else {
                        let row = Bytes::copy_from_slice(&current.base[current.row..]);
                        feed.unsent.push((row, sent, -1));
                        feed.gone.push(key.clone());
                    }
                }
            }
            task.walk_bytes -= held_entry(key, value);
            walk.entries.pop_front();
        }
        Ok(Some((feed, false)))
    }

    /// Does what a feed undoes and makes its rows a batch, if it has any.
    async fn apply(&self, feed: Feed, task: &mut WindowTask) -> Result<Option<Batch>> {
        if !feed.gone.is_empty() {
            // What the committed state does not hold needs no delete.
            let keys = feed.gone.iter().map(|k| KeyRef(k)).collect::<Vec<_>>();
            let committed = task.handle.multi_get(&keys, LAST_COMMIT).await?;
            for (key, committed) in feed.gone.into_iter().zip(committed) {
                if committed.is_some() {
                    task.overlay.delete(key);
                } else {
                    task.overlay.forget(&key);
                }
            }
        }
        task.unsent_bytes += feed.unsent.iter().map(held_row).sum::<usize>();
        task.unsent.extend(feed.unsent);
        if feed.rows.is_empty() {
            return Ok(None);
        }
        task.feed_bytes = feed.rows.iter().map(feed_cost).sum();

        let values = feed.rows.iter().map(|(base, row, ..)| &base[*row..]);
        let mut arrays = self.decode(self.spec.schema.fields(), &values.collect::<Vec<_>>())?;
        if self.spec.output == WindowOutput::Changelog {
            let mut keys = Vec::with_capacity(feed.rows.len());
            for (base, row, ..) in &feed.rows {
                let mut key = Vec::with_capacity(4 + base.len());
                key.extend_from_slice(&length(*row)?.to_be_bytes());
                key.extend_from_slice(base);
                keys.push(key);
            }
            arrays.push(Arc::new(BinaryArray::from_iter_values(keys)));
            let copies = feed.rows.iter().map(|(_, _, copy, _)| *copy);
            arrays.push(Arc::new(Int64Array::from_iter_values(copies)));
            let sent = feed.rows.iter().map(|(.., sent)| sent.as_deref());
            arrays.push(Arc::new(sent.collect::<BinaryArray>()));
        }
        let data = record_batch(&self.feed_schema, arrays, feed.rows.len())
            .map_err(|e| self.unreadable(&[], e))?;
        Ok(Some(Batch::new(data)))
    }

    /// Compares the values the exec window gave with those sent before, and keeps the differences to send. Takes as
    /// many rows as there is memory for and leaves the others in `emission`.
    fn compare(
        &self,
        made: &RecordBatch,
        emission: &mut Emission,
        task: &mut WindowTask,
    ) -> Result<Step> {
        let width = self.spec.schema.fields().len();
        let (Some(hidden), Some(results)) = (
            made.columns().get(width..width + HIDDEN),
            made.columns().get(width + HIDDEN..),
        ) else {
            return Err(internal("the window of a stream window lost a column"));
        };
        let [keys, copies, sent] = hidden else {
            return Err(internal("the window of a stream window lost a column"));
        };
        let (Some(keys), Some(copies), Some(sent)) = (
            keys.as_binary_opt::<i32>(),
            copies.as_primitive_opt::<Int64Type>(),
            sent.as_binary_opt::<i32>(),
        ) else {
            return Err(internal("the window of a stream window changed a column"));
        };
        let mut bytes = SCAN_BYTES;
        for index in 0..made.num_rows() {
            let mut result = Vec::new();
            encode_row(results, index, &mut result)
                .map_err(|e| internal(format!("a result of a stream window: {e}")))?;
            let old = sent.is_valid(index).then(|| sent.value(index));
            bytes += keys.value(index).len() + result.len();
            if old != Some(result.as_slice()) {
                let Some((start, base)) = keys.value(index).split_first_chunk::<4>() else {
                    return Err(internal("the window of a stream window lost a key"));
                };
                let row = Bytes::copy_from_slice(&base[u32::from_be_bytes(*start) as usize..]);
                let key = result_key(base, copies.value(index));
                check_state_key_len(
                    key.len(),
                    self.spec.operator.0,
                    &name_of(&self.partition, &self.order),
                )?;
                let value = encode_result(self.place, &result);
                let new = (row.clone(), Bytes::from(result), 1);
                let old = old.map(|old| (row, Bytes::copy_from_slice(old), -1));
                let waiting = held_row(&new) + old.as_ref().map_or(0, held_row);
                let needed = Overlay::entry_bytes(&key, &value) + waiting;
                if task.memory.try_grow(needed).is_err() {
                    emission.made = Some(made.slice(index, made.num_rows() - index));
                    return Ok(if index > 0 {
                        Step::Read(bytes)
                    } else {
                        Step::NeedMemory(needed)
                    });
                }
                task.overlay.put(key, value);
                task.unsent_bytes += waiting;
                task.unsent.extend(old);
                task.unsent.push_back(new);
            }
        }
        Ok(Step::Read(bytes))
    }

    /// The next batch of the rows to send.
    fn next_output(&self, task: &mut WindowTask) -> Result<Batch> {
        let mut rows = Vec::<Unsent>::new();
        let mut bytes = 0;
        while rows.len() < OUTPUT_ROWS && bytes < STEP_BYTES {
            let Some(row) = task.unsent.pop_front() else {
                break;
            };
            bytes += held_row(&row);
            rows.push(row);
        }
        task.unsent_bytes -= bytes;
        task.settle_memory();
        let values = rows.iter().map(|(row, ..)| row.as_ref());
        let mut arrays = self.decode(self.spec.schema.fields(), &values.collect::<Vec<_>>())?;
        let values = rows.iter().map(|(_, results, _)| results.as_ref());
        arrays.extend(self.decode(&self.results, &values.collect::<Vec<_>>())?);
        let data =
            record_batch(&self.output, arrays, rows.len()).map_err(|e| self.unreadable(&[], e))?;
        let weights = rows.iter().map(|(.., weight)| *weight);
        let weights = Weights::Column(Int64Array::from_iter_values(weights));
        Batch::with_weights(data, weights)
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut WindowTask) -> Result<EmitStep> {
        if task.emission.is_none() {
            if task.cursor.is_some() {
                return Err(internal("a barrier reached a stream window inside a batch"));
            }
            if task.epoch != Some(frame.epoch) {
                return Err(internal(format!(
                    "a barrier of epoch {} reached a stream window in {:?}",
                    frame.epoch.0, task.epoch
                )));
            }
            if task.negative > 0 {
                return Err(taken_back(
                    self.spec.operator,
                    name_of(&self.partition, &self.order),
                    self.spec.time.is_some(),
                    task.negative,
                ));
            }
            task.emission = Some(Emission {
                phase: Phase::Touched,
                walk: None,
                evict_us: if self.closes() {
                    task.watermark.for_eviction_us
                } else {
                    i64::MIN
                },
                local: self.window.local_state(&task.exec)?,
                feed: None,
                made: None,
                end: End::Finish,
            });
        }
        let mut read = 0;
        loop {
            if task.unsent.len() >= OUTPUT_ROWS || task.unsent_bytes >= STEP_BYTES {
                return Ok(EmitStep::Batch(self.next_output(task)?));
            }
            if read >= STEP_BYTES {
                return Ok(EmitStep::Continue);
            }
            match self.step(task).await? {
                Step::Read(bytes) => read += bytes,
                Step::NeedMemory(bytes) if task.unsent.is_empty() => {
                    return Ok(EmitStep::NeedMemory { bytes });
                }
                // Sending what is held frees memory.
                Step::NeedMemory(_) => return Ok(EmitStep::Batch(self.next_output(task)?)),
                Step::Batch(batch) => return Ok(EmitStep::Batch(batch)),
                Step::Over => break,
            }
        }
        if !task.unsent.is_empty() {
            return Ok(EmitStep::Batch(self.next_output(task)?));
        }

        let evict_us = task.emission.take().map_or(i64::MIN, |e| e.evict_us);
        if evict_us > task.closed_us {
            task.closed_us = evict_us;
            task.forget_closed(self.place)?;
        }
        if frame.kind == BarrierKind::EpochOnly {
            task.settle_memory();
            return Ok(EmitStep::Done(None));
        }
        if task.closed_us > task.deleted_us {
            task.delete_closed(self.place).await?;
            task.deleted_us = task.closed_us;
        }
        task.overlay.drain_into(task.handle.as_mut());
        let snapshot = task
            .released
            .commit(task.handle.as_mut(), frame.epoch)
            .await?;
        task.settle_memory();
        Ok(EmitStep::Done(Some(vec![snapshot])))
    }
}

/// Adds what the state holds of a row to the batch's change of it. Returns 1 when the stored copies were below zero.
fn combine(place: StatePlace, entry: &mut Entry, stored: &[u8]) -> Result<usize> {
    let Stored::Row(stored) = Stored::decode(place, stored)? else {
        return Err(corrupt(
            "a row of a stream window has the entry of a result",
        ));
    };
    if (stored.partition, stored.order) != (entry.partition, entry.order) {
        return Err(corrupt(
            "an entry of a stream window does not match its key",
        ));
    }
    entry.copies = add(entry.copies, stored.copies)?;
    Ok(usize::from(stored.copies < 0))
}

fn add(a: i64, b: i64) -> Result<i64> {
    a.checked_add(b)
        .ok_or_else(|| internal("a row of a stream window has more than 2^63 copies"))
}

/// The bytes charged for a row that waits to be sent.
fn held_row((row, results, _): &Unsent) -> usize {
    row.len() + results.len() + HELD_OVERHEAD
}

/// The bytes charged for an entry a scan read.
fn held_entry(key: &Bytes, value: &Bytes) -> usize {
    key.len() + value.len() + HELD_OVERHEAD
}

impl Feed {
    /// Room for `cost` more bytes and one more row.
    fn has_room(&self, cost: usize) -> bool {
        self.rows.len() < OUTPUT_ROWS && (self.cost == 0 || self.cost + cost <= self.limit)
    }

    /// Adds the copies of `current` before `end`, which no values were sent for. `false` when they do not all fit.
    fn fill(&mut self, current: &mut Current, end: i64) -> bool {
        while current.at < end {
            let row = (current.base.clone(), current.row, current.at, None);
            let cost = feed_cost(&row);
            if !self.has_room(cost) {
                return false;
            }
            self.cost += cost;
            self.rows.push(row);
            current.at += 1;
        }
        true
    }
}

/// The bytes charged for a row on its way to the exec window: its key and its decoded columns.
fn feed_cost((base, _, _, sent): &(Bytes, usize, i64, Option<Bytes>)) -> usize {
    2 * base.len() + sent.as_ref().map_or(0, Bytes::len) + HELD_OVERHEAD
}

/// After a refusal: a smaller step, or the `needed` bytes when it was the smallest.
fn shrink_budget(walk: &mut Walk, needed: usize) -> Step {
    if walk.budget <= LEAST_READ_BYTES {
        return Step::NeedMemory(needed);
    }
    walk.budget = (walk.budget / 4).max(LEAST_READ_BYTES);
    Step::Read(SCAN_BYTES)
}

fn record_batch(schema: &SchemaRef, arrays: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::clone(schema), arrays, &options)
        .map_err(|e| corrupt(format!("the stored rows do not fit the schema: {e}")))
}

impl StreamStateOp for StreamWindow {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async move { Ok(Box::new(self.start(ctx).await?) as LocalState) })
    }

    fn prefetch<'a>(
        &'a self,
        _input: u32,
        batch: &'a Batch,
        _budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async move {
            self.look_up(batch, task_of(local)?).await?;
            Ok(PrefetchStep::Ready)
        })
    }

    fn process(
        &self,
        _input: u32,
        _batch: &Batch,
        local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        self.store(task_of(local)?)
    }

    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async move {
            let task = task_of(local)?;
            match trigger {
                EmitTrigger::EpochStart(epoch) => {
                    task.epoch = Some(epoch.epoch);
                    task.watermark = epoch.watermark;
                }
                EmitTrigger::Watermark(view) => task.watermark = *view,
                EmitTrigger::Barrier(frame) => return self.barrier(*frame, task).await,
                EmitTrigger::ProcessingTime { .. } => {}
            }
            Ok(EmitStep::Done(None))
        })
    }

    /// Spills the rows of the partition a barrier is at. The rest of what is held is what the next checkpoint writes.
    fn spill<'a>(
        &'a self,
        ctx: &'a StreamTaskContext,
        target: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            match &mut task_of(local)?.emission {
                Some(emission) => {
                    self.window
                        .spill(&mut emission.local, target, &ctx.exec)
                        .await
                }
                None => Ok(0),
            }
        })
    }
}
