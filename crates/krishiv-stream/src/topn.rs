// SPDX-License-Identifier: Apache-2.0

//! The streaming top-N (design T034, D4): the rows whose `row_number`, `rank` or `dense_rank` in their partition is at
//! most `n`. With no partition columns it is `ORDER BY ... LIMIT n` over a stream.
//!
//! The result depends on the rows that arrived, not on their order: rows that tie are told apart by their own bytes.
//! Only the input's columns are emitted, not the rank.
//!
//! State is one table. A partition's keys share a prefix (the key group, the partition's event time when it has one,
//! the partition columns), then a row's key goes on with its order key and the row itself, so a scan of the prefix
//! reads the partition in order. The value holds how many copies of the row arrived and how many were emitted.
//! - An insert-only input never needs a row past the limit again: the next barrier removes it, so a checkpoint holds
//!   only the rows in the top `n`. For `row_number` that is at most `n` rows a partition. `rank` and `dense_rank` keep
//!   every tie, so an order value that keeps arriving in rows that differ grows the state without limit unless the
//!   partition closes. Equal rows share one entry.
//! - An input that retracts keeps every row, because a retraction lets a later row back in.
//! - A partition with an event time closes when the watermark reaches that time: its state goes, and rows that come
//!   later are dropped and counted.
//!
//! Writes stay in an overlay until a checkpoint, as in the other stateful operators. At a barrier the output is made
//! in steps, each of a bounded number of bytes, and a step that gets no memory changes nothing.

pub mod lower;
pub(crate) mod order_key;
mod partition;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{Schema, SchemaRef};
use bytes::{BufMut, Bytes, BytesMut};
use futures::future::BoxFuture;
use krishiv_common::error::{CannotLoadStateStoreUncategorized, InternalError, KrishivError};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::rows::norm_key::{
    NormKeyEncoder, check_state_key_len, prefix_successor, state_name,
};
use krishiv_exec::rows::row_value::{decode_rows, encode_row};
use krishiv_exec::window::RankLike;
use krishiv_exec::{LocalState, OperatorOutput, Result, SortKey};
use krishiv_memory::Reservation;
use krishiv_state::key::{encode_key, encode_window_key, slot_end, slot_start};
use krishiv_state::{KeyGroup, KeyRef, StateBackend, StateHandle, StateOperatorId};
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, WatermarkView};

use self::order_key::OrderKeyEncoder;
use self::partition::{Entry, Ranker, TAG_HEADER, TAG_ROW, Visit, Walk, split_key};
use crate::columns::{event_times, key_column};
use crate::context::StreamTaskContext;
use crate::dedup::{DedupKeyPart, DedupTime};
use crate::ivm_state::{taken_back, unreadable};
use crate::join::layout::NULL_TIME;
use crate::join::overlay::{Overlay, Span};
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, StatePlace, open_state};

/// The state table's base name.
pub(crate) const STATE_NAME: &str = "topn_rows";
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

/// What a barrier emits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopNOutput {
    /// What changed since the last barrier, as weighted rows. A partition that closes is not retracted.
    Changelog,
    /// Every partition's top `n`, whole. State is never evicted and no row is late.
    Complete,
    /// A partition's top `n` once, when the watermark closes it. Needs an event time.
    Append,
}

/// What a [`StreamTopN`] is made from.
#[derive(Debug, Clone)]
pub struct StreamTopNSpec {
    /// The operator's id in the checkpoint.
    pub operator: StateOperatorId,
    /// The input's schema, also the output's.
    pub schema: SchemaRef,
    /// The partition columns. None: one partition.
    pub partition_by: Vec<DedupKeyPart>,
    /// The order inside a partition.
    pub order_by: Vec<SortKey>,
    /// The rank function that is compared with `limit`.
    pub function: RankLike,
    /// The highest rank kept, at least 1.
    pub limit: u64,
    /// The input may take rows back (weights below zero).
    pub retracts: bool,
    /// The partition column whose event time closes a partition.
    pub time: Option<DedupTime>,
    /// What a barrier emits.
    pub output: TopNOutput,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The place of the state in the operator's instance.
    pub layout: OperatorLayout,
    /// The snapshots to start from; empty for a new query.
    pub restore: Option<RestoreFrom>,
}

/// The top-N operator.
#[derive(Debug)]
pub struct StreamTopN {
    spec: StreamTopNSpec,
    partition: NormKeyEncoder,
    order: OrderKeyEncoder,
    /// Where the operator's rows are in its state.
    place: StatePlace,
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
#[derive(Debug)]
struct Emission {
    phase: Phase,
    walk: Option<Walk>,
    /// The watermark partitions close at.
    evict_us: i64,
}

#[derive(Debug, Clone, Copy)]
enum Phase {
    /// The partitions the epoch changed.
    Touched,
    /// The partitions that close, from this key group on.
    Closing(u32),
    /// Every partition, from this key group on.
    Every(u32),
    Over,
}

/// The writes and rows of one step of a scan.
#[derive(Debug, Default)]
struct Edits {
    puts: Vec<(Bytes, Bytes)>,
    gone: Vec<Bytes>,
    out: Vec<(Bytes, i64)>,
}

/// How a step of a scan ended.
enum Step {
    Read(usize),
    /// The bytes the step needs.
    NeedMemory(usize),
    Over,
}

#[derive(Debug, Default)]
struct TopNCounters {
    /// Rows dropped because their partition was closed.
    late: u64,
}

struct TopNTask {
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
    /// Rows to send, with their weight or count.
    unsent: VecDeque<(Bytes, i64)>,
    unsent_bytes: usize,
    counters: TopNCounters,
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

fn task_of(local: &mut LocalState) -> Result<&mut TopNTask> {
    local
        .downcast_mut::<TopNTask>()
        .ok_or_else(|| internal("a stream top-N got the local state of another operator"))
}

fn length(len: usize) -> Result<u32> {
    u32::try_from(len).map_err(|_| internal("a key of a stream top-N is over 4 GiB"))
}

/// The first key after every key that starts with `prefix`.
fn after(prefix: &[u8]) -> Result<Bytes> {
    prefix_successor(prefix)
        .map(Bytes::from)
        .ok_or_else(|| internal("a partition of a stream top-N has no key after it"))
}

/// The key group a state key starts with.
fn group_of(key: &[u8]) -> Result<KeyGroup> {
    key.first_chunk::<2>()
        .and_then(|b| KeyGroup::new(u32::from(u16::from_be_bytes(*b))))
        .ok_or_else(|| corrupt("a key of a stream top-N has no key group"))
}

fn key_group(group: u32) -> Result<KeyGroup> {
    KeyGroup::new(group).ok_or_else(|| internal(format!("{group} is not a key group")))
}

impl TopNTask {
    fn settle_memory(&mut self) {
        let held = self.overlay.held_bytes() + self.touched_bytes + self.unsent_bytes;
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
                    "a stream top-N is ordered by column {} of {}",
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

impl StreamTopN {
    /// The operator of `spec`.
    ///
    /// # Errors
    ///
    /// `INTERNAL_ERROR` for a spec no plan should give: a limit of 0, append output without an event time, an event time
    /// that is not a partition column, a column that does not exist. An order or partition type that has no key
    /// encoding.
    pub fn new(spec: StreamTopNSpec) -> Result<Self> {
        if spec.limit == 0 {
            return Err(internal("a stream top-N needs a limit of at least 1"));
        }
        if spec.output == TopNOutput::Append && spec.time.is_none() {
            return Err(internal(
                "a stream top-N in append mode needs a partition column with a watermark",
            ));
        }
        let fields = spec.schema.fields();
        if let Some(time) = &spec.time
            && !spec.partition_by.iter().any(|p| p.ordinal == time.ordinal)
        {
            return Err(internal(
                "the event time of a stream top-N is not a partition column",
            ));
        }
        // The state prefix holds the window end, so the partition keys must include it.
        if let Some(time) = &spec.time
            && time.window
            && !spec
                .partition_by
                .iter()
                .any(|p| p.ordinal == time.ordinal && matches!(p.field, None | Some(1)))
        {
            return Err(internal(
                "a stream top-N keyed by its window without the window end",
            ));
        }
        if let Some(part) = spec.partition_by.iter().find(|p| p.ordinal >= fields.len()) {
            return Err(internal(format!(
                "a stream top-N is partitioned by column {} of {}",
                part.ordinal,
                fields.len()
            )));
        }
        let (partition, order) = encoders(&spec.partition_by, &spec.order_by, &spec.schema)?;
        let place = spec.layout.place(&name_of(&partition, &order))?;
        Ok(Self {
            spec,
            partition,
            order,
            place,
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

    fn ranker(&self) -> Ranker {
        Ranker::new(self.spec.function, self.spec.limit)
    }

    /// Partitions close, so rows can be late.
    fn closes(&self) -> bool {
        self.spec.time.is_some() && self.spec.output != TopNOutput::Complete
    }

    /// The barrier has work for the partitions the epoch changed.
    fn tracks_partitions(&self) -> bool {
        match self.spec.output {
            TopNOutput::Changelog => true,
            TopNOutput::Append => !self.spec.retracts,
            TopNOutput::Complete => false,
        }
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<TopNTask> {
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
        Ok(TopNTask {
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
            counters: TopNCounters::default(),
        })
    }

    /// The batch's rows by state key, each with the sum of its weights as `copies`, and how many rows are late.
    fn changes(&self, batch: &Batch, task: &TopNTask) -> Result<(BTreeMap<Bytes, Entry>, u64)> {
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
                    "a stream top-N over an insert-only input got a retraction",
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
                sent: 0,
            };
            let mut key = Vec::with_capacity(prefix.len() + 1 + order.len() + 64);
            key.extend_from_slice(&prefix);
            key.push(TAG_ROW);
            key.extend_from_slice(order);
            encode_row(data.columns(), row, &mut key)
                .map_err(|e| internal(format!("a row of a stream top-N has no encoding: {e}")))?;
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
        if !self.spec.retracts {
            self.trim(&mut changes)?;
        }
        Ok((changes, late))
    }

    /// Drops the rows that are past the limit among the batch's own rows, which no later insert lets back in.
    fn trim(&self, changes: &mut BTreeMap<Bytes, Entry>) -> Result<()> {
        let mut ranker = self.ranker();
        let mut partition = Bytes::new();
        let mut failed = None;
        changes.retain(|key, entry| match split_key(key, entry) {
            Ok(split) => {
                if split.partition != partition.as_ref() {
                    partition = key.slice(..split.partition.len());
                    ranker.restart();
                }
                entry.copies = ranker.keep(split.order, entry.copies);
                entry.copies > 0
            }
            Err(e) => {
                failed = Some(e);
                false
            }
        });
        failed.map_or(Ok(()), Err)
    }

    async fn look_up(&self, batch: &Batch, task: &mut TopNTask) -> Result<()> {
        task.cursor = None;
        if task.epoch.is_none() {
            return Err(internal("a stream top-N got a batch before an epoch"));
        }
        if batch.data().num_columns() != self.spec.schema.fields().len() {
            return Err(internal(format!(
                "a stream top-N of {} columns got a batch of {}",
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
    fn store(&self, task: &mut TopNTask) -> Result<OperatorOutput> {
        let Some(cursor) = task.cursor.take() else {
            return Err(internal("a stream top-N got a batch it did not look up"));
        };
        let mut bytes = 0;
        let mut touched = Vec::<Bytes>::new();
        for (key, entry) in &cursor.entries {
            bytes += Overlay::entry_bytes(key, &entry.encode(self.place));
            if self.tracks_partitions() {
                let prefix = key.slice(..split_key(key, entry)?.partition.len());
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
            if entry.is_empty() {
                task.overlay.delete(key);
            } else {
                task.overlay.put(key, entry.encode(self.place));
            }
        }
        task.settle_memory();
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    /// The next scan of the barrier's output, or `None` when all are done.
    fn next_walk(&self, task: &mut TopNTask) -> Result<Option<Walk>> {
        loop {
            let Some(emission) = &mut task.emission else {
                return Ok(None);
            };
            let (visit, from, to) = match emission.phase {
                Phase::Touched => {
                    let Some(prefix) = task.touched.pop_first() else {
                        emission.phase = match self.spec.output {
                            TopNOutput::Append if emission.evict_us > task.closed_us => {
                                Phase::Closing(task.groups.start)
                            }
                            _ => Phase::Over,
                        };
                        continue;
                    };
                    task.touched_bytes -= prefix.len() + HELD_OVERHEAD;
                    let visit = if self.spec.output == TopNOutput::Changelog {
                        Visit::Changes
                    } else {
                        // A partition that closes now is read whole below.
                        let (_, open) = self.place.expired(group_of(&prefix)?, emission.evict_us);
                        if prefix < open {
                            continue;
                        }
                        Visit::Prune
                    };
                    let to = after(&prefix)?;
                    (visit, prefix, to)
                }
                Phase::Closing(group) | Phase::Every(group) if group >= task.groups.end => {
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
                    (
                        Visit::Final,
                        from,
                        self.place.expired(group, emission.evict_us).1,
                    )
                }
                Phase::Every(group) => {
                    emission.phase = Phase::Every(group + 1);
                    let group = key_group(group)?;
                    let from = slot_start(group, self.place.slot);
                    let to = slot_end(group, self.place.slot);
                    (Visit::All, from, to)
                }
                Phase::Over => return Ok(None),
            };
            return Ok(Some(Walk {
                visit,
                from,
                to,
                budget: FIRST_READ_BYTES,
                partition: None,
                ranker: self.ranker(),
                header: 0,
                seen: 0,
                total: 0,
            }));
        }
    }

    /// Reads the next part of the scan and applies it, or changes nothing when there is no memory for it.
    async fn step(&self, task: &mut TopNTask) -> Result<Step> {
        let held = task.emission.as_mut().and_then(|e| e.walk.take());
        let Some(walk) = (match held {
            Some(walk) => Some(walk),
            None => self.next_walk(task)?,
        }) else {
            return Ok(Step::Over);
        };
        let mut next = walk.clone();
        let span = Span {
            from: &walk.from,
            to: &walk.to,
            committed_from: &walk.from,
        };
        let read = task
            .overlay
            .read(task.handle.as_ref(), LAST_COMMIT, span, walk.budget);
        let chunk = read.await?;

        let mut edits = Edits::default();
        let mut bytes = SCAN_BYTES;
        let mut stopped = false;
        for (key, value) in &chunk.entries {
            bytes += key.len() + value.len();
            self.visit(&mut next, key, value, &mut edits)?;
            if self.has_every_change(&next) {
                stopped = true;
                break;
            }
        }
        let mut from = if stopped { None } else { chunk.next };
        // Nothing more of this partition is emitted, and nothing of it is removed.
        if let (Some(key), Some(partition)) = (&from, &next.partition)
            && next.ranker.past()
            && key.starts_with(partition)
            && (next.visit == Visit::Final || next.visit == Visit::All && self.spec.retracts)
        {
            from = Some(after(partition)?).filter(|key| *key < next.to);
        }
        if from.is_none() {
            self.close_header(&next, &mut edits);
        }

        // What the committed state does not hold needs no delete.
        let keys = edits.gone.iter().map(|k| KeyRef(k)).collect::<Vec<_>>();
        let committed = if keys.is_empty() {
            Vec::new()
        } else {
            let read = task.handle.multi_get(&keys, LAST_COMMIT);
            read.await?
        };
        let nothing = Bytes::new();
        let puts = edits.puts.iter().map(|(k, v)| Overlay::entry_bytes(k, v));
        let gone = edits.gone.iter().map(|k| Overlay::entry_bytes(k, &nothing));
        let out: usize = edits.out.iter().map(|(row, _)| held_row(row)).sum();
        let needed = puts.chain(gone).sum::<usize>() + out;
        if task.memory.try_grow(needed).is_err() {
            let smaller = walk.budget > LEAST_READ_BYTES;
            if let Some(emission) = &mut task.emission {
                emission.walk = Some(Walk {
                    budget: (walk.budget / 4).max(LEAST_READ_BYTES),
                    ..walk
                });
            }
            return Ok(if smaller {
                Step::Read(bytes)
            } else {
                Step::NeedMemory(needed)
            });
        }
        for (key, value) in edits.puts {
            task.overlay.put(key, value);
        }
        for (key, committed) in edits.gone.into_iter().zip(committed) {
            if committed.is_some() {
                task.overlay.delete(key);
            } else {
                task.overlay.forget(&key);
            }
        }
        task.unsent.extend(edits.out);
        task.unsent_bytes += out;
        task.settle_memory();
        if let (Some(from), Some(emission)) = (from, &mut task.emission) {
            next.from = from;
            next.budget = next.budget.saturating_mul(2).min(STEP_BYTES);
            emission.walk = Some(next);
        }
        Ok(Step::Read(bytes))
    }

    /// Applies one entry of a scan.
    fn visit(&self, walk: &mut Walk, key: &Bytes, value: &[u8], edits: &mut Edits) -> Result<()> {
        let entry = Entry::decode(self.place, value).map_err(|e| self.unreadable(key, e))?;
        let split = split_key(key, &entry).map_err(|e| self.unreadable(key, e))?;
        if walk.partition.as_deref() != Some(split.partition) {
            walk.partition = Some(Bytes::copy_from_slice(split.partition));
            walk.ranker.restart();
        }
        match split.tag {
            TAG_HEADER => {
                walk.header = entry.sent;
                return Ok(());
            }
            TAG_ROW => {}
            tag => {
                let error = corrupt(format!("a stream top-N has a key with the tag {tag}"));
                return Err(self.unreadable(key, error));
            }
        }
        let kept = walk.ranker.keep(split.order, entry.copies);
        // An insert-only input never needs the copies past the limit again.
        let copies = if self.spec.retracts {
            entry.copies
        } else {
            kept
        };
        let mut left = Entry { copies, ..entry };
        let mut emitted = kept;
        match walk.visit {
            Visit::Changes => {
                emitted = kept - entry.sent;
                left.sent = kept;
                walk.seen = add(walk.seen, entry.sent)?;
                walk.total = add(walk.total, kept)?;
            }
            Visit::Prune => emitted = 0,
            Visit::Final => left = entry,
            Visit::All => {}
        }
        if emitted != 0 {
            edits.out.push((key.slice(split.row..), emitted));
        }
        if left != entry {
            if left.is_empty() {
                edits.gone.push(key.clone());
            } else {
                edits.puts.push((key.clone(), left.encode(self.place)));
            }
        }
        Ok(())
    }

    /// The rest of the partition holds neither a kept row nor one that was emitted.
    fn has_every_change(&self, walk: &Walk) -> bool {
        walk.visit == Visit::Changes
            && self.spec.retracts
            && walk.ranker.past()
            && walk.seen >= walk.header
    }

    /// Stores how many copies of the partition are in the changelog, for [`Self::has_every_change`] at a later barrier.
    fn close_header(&self, walk: &Walk, edits: &mut Edits) {
        let Some(partition) = &walk.partition else {
            return;
        };
        if walk.visit != Visit::Changes || !self.spec.retracts || walk.total == walk.header {
            return;
        }
        let mut key = BytesMut::with_capacity(partition.len() + 1);
        key.put_slice(partition);
        key.put_u8(TAG_HEADER);
        let key = key.freeze();
        if walk.total == 0 {
            edits.gone.push(key);
            return;
        }
        let entry = Entry {
            // A partition's prefix was read from an entry that gives its length in 32 bits.
            partition: u32::try_from(partition.len()).unwrap_or(u32::MAX),
            order: 0,
            copies: 0,
            sent: walk.total,
        };
        edits.puts.push((key, entry.encode(self.place)));
    }

    /// The next batch of the rows to send.
    fn next_output(&self, task: &mut TopNTask) -> Result<Batch> {
        let weighted = self.spec.output == TopNOutput::Changelog;
        let mut rows = Vec::<Bytes>::new();
        let mut weights = Vec::<i64>::new();
        let mut bytes = 0;
        while rows.len() < OUTPUT_ROWS && bytes < STEP_BYTES {
            let Some((row, count)) = task.unsent.front_mut() else {
                break;
            };
            bytes += row.len();
            rows.push(row.clone());
            if weighted {
                weights.push(*count);
            } else {
                *count -= 1;
            }
            if weighted || *count == 0 {
                task.unsent_bytes -= held_row(row);
                task.unsent.pop_front();
            }
        }
        task.settle_memory();
        let values = rows.iter().map(AsRef::as_ref).collect::<Vec<&[u8]>>();
        let arrays = decode_rows(self.spec.schema.fields(), &values)
            .map_err(|e| corrupt(format!("a stored row is unreadable: {e}")))
            .map_err(|e| self.unreadable(&[], e))?;
        let options = RecordBatchOptions::new().with_row_count(Some(values.len()));
        let schema = Arc::clone(&self.spec.schema);
        let data = RecordBatch::try_new_with_options(schema, arrays, &options)
            .map_err(|e| corrupt(format!("the stored rows do not fit the schema: {e}")))
            .map_err(|e| self.unreadable(&[], e))?;
        if weighted {
            Ok(Batch::with_weights(
                data,
                Weights::Column(Int64Array::from(weights)),
            )?)
        } else {
            Ok(Batch::new(data))
        }
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut TopNTask) -> Result<EmitStep> {
        if task.emission.is_none() {
            if task.cursor.is_some() {
                return Err(internal("a barrier reached a stream top-N inside a batch"));
            }
            if task.epoch != Some(frame.epoch) {
                return Err(internal(format!(
                    "a barrier of epoch {} reached a stream top-N in {:?}",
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
                phase: if self.spec.output == TopNOutput::Complete {
                    Phase::Every(task.groups.start)
                } else {
                    Phase::Touched
                },
                walk: None,
                evict_us: if self.closes() {
                    task.watermark.for_eviction_us
                } else {
                    i64::MIN
                },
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
    let stored = Entry::decode(place, stored)?;
    if (stored.partition, stored.order) != (entry.partition, entry.order) {
        return Err(corrupt("an entry of a stream top-N does not match its key"));
    }
    entry.copies = add(entry.copies, stored.copies)?;
    entry.sent = stored.sent;
    Ok(usize::from(stored.copies < 0))
}

fn add(a: i64, b: i64) -> Result<i64> {
    a.checked_add(b)
        .ok_or_else(|| internal("a row of a stream top-N has more than 2^63 copies"))
}

/// The bytes charged for a row that waits to be sent: its encoded bytes and the entry that holds them.
fn held_row(row: &Bytes) -> usize {
    row.len() + HELD_OVERHEAD
}

impl StreamStateOp for StreamTopN {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.spec.schema)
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

    /// Nothing to spill: what is held is what the next checkpoint writes.
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}
