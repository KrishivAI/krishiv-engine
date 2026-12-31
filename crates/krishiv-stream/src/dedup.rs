// SPDX-License-Identifier: Apache-2.0
//! `dropDuplicates` and `dropDuplicatesWithinWatermark` on a stream: the first row of every key passes, later ones are
//! dropped.
//!
//! What is stored, and for how long:
//!
//! - [`DedupKind::Keys`]: one entry per key, under its exact event time when the event time is part of the key. Such
//!   an entry leaves once the watermark reaches its time; without the event time in the key nothing ever leaves.
//! - [`DedupKind::WithinWatermark`]: one entry per key with the time it expires, the first row's event time plus the
//!   watermark delay (later duplicates do not extend it), and an index of the entries by that time.
//!
//! Rows are compared before the watermark of their own epoch evicts anything, as Spark does: the barrier evicts.
//! Writes stay in the [`Overlay`] until a checkpoint barrier commits them, so between checkpoints an evicted entry may
//! still be in the committed state; `evicted_us` tells it from a live one.
//!
//! A task restores from one snapshot that covers all its key groups, so a query can restart with as many tasks or with
//! a multiple of them, each owning part of one old task's groups. With any other number (fewer tasks, or 3 to 4) a new
//! task spans the groups of several old ones and the restart fails with an error: a [`StateBackend`] opens one
//! snapshot, so their state cannot be put together.
//!
//! [`lower`] makes the operator's [`StreamDedupSpec`] from its plan node.

use std::collections::{BTreeSet, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use krishiv_common::error::{CannotLoadStateStoreUncategorized, InternalError, KrishivError};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::rows::norm_key::{NormKeyEncoder, check_state_key_len};
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_memory::Reservation;
use krishiv_state::key::{encode_key, encode_window_key};
use krishiv_state::{
    KeyGroup, KeyRef, StateBackend, StateHandle, StateNamespace, StateOperatorId, StateSnapshot,
};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, NoDataEpoch, WatermarkView};

use crate::columns::{event_times, key_column};
use crate::context::StreamTaskContext;
use crate::ivm_state::sources;
use crate::join::layout::{NULL_TIME, ROW_PREFIX_LEN, expired_buckets};
use crate::join::overlay::Overlay;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;

pub mod lower;
#[cfg(test)]
mod tests;

/// Reads see the last committed state.
const LAST_COMMIT: EpochId = EpochId(u64::MAX);

/// The flag byte of a value without a TTL stamp (S14); the operator's own bytes follow it.
const NO_TTL: u8 = 0x00;

/// Deletes waiting in the state handle before they are written out ahead of the commit.
const FLUSH_BYTES: usize = 8 << 20;

/// One column of the key. NULL equals NULL.
///
/// A window is two parts, its start and its end, as the exchange in front of the operator is keyed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupKeyPart {
    /// The column.
    pub ordinal: usize,
    /// The field of the column that is the key, when the column is a window.
    pub field: Option<usize>,
    /// The key's Spark type.
    pub data_type: DataType,
}

/// The event time column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedupTime {
    /// The column.
    pub ordinal: usize,
    /// Whether it is a window, whose end is the event time.
    pub window: bool,
}

/// Which duplicates are dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupKind {
    /// `dropDuplicates`: every later row of a key.
    Keys,
    /// `dropDuplicatesWithinWatermark`: later rows until the first row's entry expires.
    WithinWatermark {
        /// The watermark's delay.
        delay_us: i64,
    },
}

/// A deduplication: its input, its key and its state.
#[derive(Debug, Clone)]
pub struct StreamDedupSpec {
    /// The operator's id in the query.
    pub operator: StateOperatorId,
    /// The input's schema, which is the output's.
    pub schema: SchemaRef,
    /// The key.
    pub keys: Vec<DedupKeyPart>,
    /// The event time, when the input has a watermark.
    pub time: Option<DedupTime>,
    /// Which duplicates are dropped.
    pub kind: DedupKind,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The snapshots to start from; empty for a new query.
    pub restore: Vec<StateSnapshot>,
}

/// The streaming deduplication operator.
#[derive(Debug)]
pub struct StreamDedup {
    spec: StreamDedupSpec,
    encoder: NormKeyEncoder,
    /// Whether entries are stored under their event time.
    time_keyed: bool,
}

/// One state namespace of a task: what is committed, and the writes since.
struct Table {
    handle: Box<dyn StateHandle>,
    overlay: Overlay,
}

/// What one task's deduplication did since it started: plain numbers that the driver reads and adds up.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DedupCounters {
    /// Rows at or before the late watermark.
    pub late_rows: u64,
    /// Rows whose key was already there.
    pub duplicate_rows: u64,
    /// Rows that passed and were stored.
    pub stored_rows: u64,
}

/// One task's state.
struct DedupTask {
    groups: Range<u32>,
    released: ReleasedThrough,
    memory: Reservation,
    epoch: Option<EpochId>,
    watermark: WatermarkView,
    /// Entries up to this time are evicted, even where a delete is still to be committed.
    evicted_us: i64,
    /// `evicted_us` at the last checkpoint: the committed state holds nothing up to it.
    deleted_us: i64,
    entries: Table,
    /// The entries by expiry time ([`DedupKind::WithinWatermark`] only).
    index: Option<Table>,
    /// The key groups with writes in the overlay.
    held: BTreeSet<KeyGroup>,
    /// The batch between `prefetch` and `process`.
    cursor: Option<Cursor>,
    counters: DedupCounters,
}

/// A batch whose keys were looked up.
struct Cursor {
    num_rows: usize,
    late: u64,
    rows: Vec<KeyedRow>,
}

struct KeyedRow {
    row: u32,
    group: KeyGroup,
    /// The key in the entries' namespace.
    key: Bytes,
    norm_key: Vec<u8>,
    event_us: Option<i64>,
    /// Whether a live entry holds the key.
    present: bool,
}

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

fn corrupt(message: String) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(message))
}

fn task_of(local: &mut LocalState) -> Result<&mut DedupTask> {
    local
        .downcast_mut::<DedupTask>()
        .ok_or_else(|| internal("a stream deduplication was given another operator's state"))
}

/// The entry of an index key: the same group and key, without the expiry time.
fn entry_of(group: KeyGroup, index_key: &[u8]) -> Result<Bytes> {
    let norm_key = index_key
        .get(ROW_PREFIX_LEN..)
        .ok_or_else(|| corrupt(format!("an expiry index key of {} bytes", index_key.len())))?;
    Ok(encode_key(group, norm_key))
}

fn expiry_value(expires_us: i64) -> Bytes {
    let mut value = Vec::with_capacity(9);
    value.push(NO_TTL);
    value.extend_from_slice(&expires_us.to_be_bytes());
    value.into()
}

fn expiry_of(value: &[u8]) -> Result<i64> {
    match value.split_first() {
        Some((&NO_TTL, expires)) => <[u8; 8]>::try_from(expires).ok().map(i64::from_be_bytes),
        _ => None,
    }
    .ok_or_else(|| {
        corrupt(format!(
            "a deduplication entry of {} bytes is not an expiry time",
            value.len()
        ))
    })
}

impl DedupTask {
    /// Returns the memory of the writes that are gone.
    fn settle_memory(&mut self) {
        let index = self.index.as_ref().map_or(0, |t| t.overlay.held_bytes());
        let held = self.entries.overlay.held_bytes() + index;
        self.memory.shrink(self.memory.size().saturating_sub(held));
    }

    /// Forgets the waiting writes that expired by `evicted_us`.
    fn forget_expired(&mut self) -> Result<()> {
        for &group in &self.held {
            let (from, to) = expired_buckets(group, self.evicted_us);
            match &mut self.index {
                None => drop(self.entries.overlay.forget_range(&from, &to)),
                Some(index) => {
                    for key in index.overlay.forget_range(&from, &to) {
                        self.entries.overlay.forget(&entry_of(group, &key)?);
                    }
                }
            }
        }
        Ok(())
    }

    /// Deletes the committed entries that expired by `evicted_us`.
    async fn delete_expired(&mut self) -> Result<()> {
        for group in self.groups.clone() {
            let group = KeyGroup::new(group)
                .ok_or_else(|| internal(format!("key group {group} does not exist")))?;
            let (from, to) = expired_buckets(group, self.evicted_us);
            let Some(index) = &mut self.index else {
                self.entries.handle.delete_range(KeyRef(&from), KeyRef(&to));
                continue;
            };
            let mut found = false;
            {
                let mut expired = index
                    .handle
                    .scan_range(KeyRef(&from), KeyRef(&to), LAST_COMMIT);
                while let Some(entry) = expired.next().await {
                    let (key, _) = entry?;
                    found = true;
                    self.entries.handle.delete(entry_of(group, &key)?);
                    if self.entries.handle.buffered_bytes() >= FLUSH_BYTES {
                        self.entries.handle.flush().await?;
                    }
                }
            }
            if found {
                index.handle.delete_range(KeyRef(&from), KeyRef(&to));
            }
        }
        Ok(())
    }
}

/// The name of the namespace of the entries of a deduplication of `kind` whose keys `encoder` writes.
pub(crate) fn entries_name(encoder: &NormKeyEncoder, kind: DedupKind) -> String {
    encoder.state_name(match kind {
        DedupKind::Keys => "dedup_keys",
        DedupKind::WithinWatermark { .. } => "dedup_expiry",
    })
}

/// The name of the namespace of the expiry index of a deduplication within the watermark. A plan declares it
/// next to the entries: a restart restores the declared states only.
pub(crate) fn index_name(encoder: &NormKeyEncoder) -> String {
    encoder.state_name("dedup_expiry_index")
}

impl StreamDedup {
    /// The operator of `spec`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a spec that does not fit its schema.
    pub fn new(spec: StreamDedupSpec) -> Result<Self> {
        if spec.keys.is_empty() {
            return Err(internal("a stream deduplication without a key"));
        }
        let columns = spec.schema.fields().len();
        let ordinals = spec.keys.iter().map(|k| k.ordinal);
        if let Some(bad) = ordinals
            .chain(spec.time.map(|t| t.ordinal))
            .find(|&o| o >= columns)
        {
            return Err(internal(format!(
                "a stream deduplication reads column {bad} of {columns}"
            )));
        }
        if spec.time.is_none() && spec.kind != DedupKind::Keys {
            return Err(internal(
                "a deduplication within the watermark has no event time",
            ));
        }
        let types: Vec<DataType> = spec.keys.iter().map(|k| k.data_type.clone()).collect();
        let time_keyed = spec.kind == DedupKind::Keys
            && spec
                .time
                .is_some_and(|time| spec.keys.iter().any(|k| k.ordinal == time.ordinal));
        Ok(Self {
            encoder: NormKeyEncoder::new(&types)?,
            spec,
            time_keyed,
        })
    }

    /// What the task that owns `local` did so far.
    ///
    /// # Errors
    ///
    /// An internal error when `local` is another operator's.
    pub fn counters(&self, local: &mut LocalState) -> Result<DedupCounters> {
        Ok(task_of(local)?.counters)
    }

    /// Whether a watermark removes entries.
    fn evicts(&self) -> bool {
        self.time_keyed || self.spec.kind != DedupKind::Keys
    }

    /// The name of the entries' namespace; the key format is part of it.
    fn entries_name(&self) -> String {
        entries_name(&self.encoder, self.spec.kind)
    }

    async fn open(&self, ctx: &StreamTaskContext, name: String) -> Result<Table> {
        let namespace = StateNamespace {
            query: ctx.query,
            operator: self.spec.operator,
            name: name.into(),
        };
        let groups = &ctx.key_groups;
        let from = sources(&self.spec.restore, &namespace, groups)?;
        let handle = self
            .spec
            .backend
            .open(&namespace, ctx.generation, groups.clone(), &from)
            .await?;
        Ok(Table {
            handle,
            overlay: Overlay::default(),
        })
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<DedupTask> {
        let entries = self.open(ctx, self.entries_name()).await?;
        let index = match self.spec.kind {
            DedupKind::Keys => None,
            DedupKind::WithinWatermark { .. } => {
                Some(self.open(ctx, index_name(&self.encoder)).await?)
            }
        };
        Ok(DedupTask {
            groups: ctx.key_groups.clone(),
            released: ctx.released.clone(),
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
            evicted_us: i64::MIN,
            deleted_us: i64::MIN,
            entries,
            index,
            held: BTreeSet::new(),
            cursor: None,
            counters: DedupCounters::default(),
        })
    }

    /// The rows of `batch` that are not late, with their keys, and how many are late.
    fn keyed_rows(&self, batch: &RecordBatch, task: &DedupTask) -> Result<(Vec<KeyedRow>, u64)> {
        let num_rows = batch.num_rows();
        let keys = self
            .spec
            .keys
            .iter()
            .map(|k| key_column(batch, k.ordinal, k.field))
            .collect::<Result<Vec<ArrayRef>>>()?;
        let encoded = self.encoder.encode(&keys, num_rows)?;
        let groups = self.encoder.key_groups(&keys, num_rows)?;
        let times = match self.spec.time {
            Some(time) => event_times(batch, time.ordinal, time.window)?,
            None => vec![None; num_rows],
        };
        let name = self.entries_name();
        let mut late = 0;
        let mut rows = Vec::with_capacity(num_rows);
        for (row, ((norm_key, group), event_us)) in
            (0u32..).zip(encoded.into_iter().zip(groups).zip(times))
        {
            if event_us.is_some_and(|event| event <= task.watermark.for_late_events_us) {
                late += 1;
                continue;
            }
            let group = KeyGroup::new(u32::from(group))
                .filter(|_| task.groups.contains(&u32::from(group)))
                .ok_or_else(|| {
                    internal(format!("a row of key group {group} reached the wrong task"))
                })?;
            let key = match self.spec.kind {
                DedupKind::Keys => {
                    let time = event_us.filter(|_| self.time_keyed).unwrap_or(NULL_TIME);
                    encode_window_key(group, time, &norm_key)
                }
                DedupKind::WithinWatermark { .. } => encode_key(group, &norm_key),
            };
            // The index key is the longest one.
            check_state_key_len(ROW_PREFIX_LEN + norm_key.len(), self.spec.operator.0, &name)?;
            rows.push(KeyedRow {
                row,
                group,
                key,
                norm_key,
                event_us,
                present: false,
            });
        }
        Ok((rows, late))
    }

    /// Whether the committed value of `row`'s key is an entry that was not evicted.
    fn live(&self, row: &KeyedRow, value: &[u8], evicted_us: i64) -> Result<bool> {
        let until = match self.spec.kind {
            DedupKind::Keys if value != [NO_TTL] => {
                return Err(corrupt(format!(
                    "a deduplication key with a value of {} bytes",
                    value.len()
                )));
            }
            DedupKind::Keys => row
                .event_us
                .filter(|_| self.time_keyed)
                .unwrap_or(NULL_TIME),
            DedupKind::WithinWatermark { .. } => expiry_of(value)?,
        };
        Ok(until > evicted_us)
    }

    async fn look_up(&self, batch: &Batch, task: &mut DedupTask) -> Result<()> {
        if task.epoch.is_none() {
            return Err(internal(
                "a stream deduplication got a batch before an epoch began",
            ));
        }
        if !batch.is_unweighted() {
            return Err(internal("a stream deduplication reads append-only input"));
        }
        let data = batch.data();
        let columns = self.spec.schema.fields().len();
        if data.num_columns() != columns {
            return Err(internal(format!(
                "a stream deduplication of {columns} columns got {}",
                data.num_columns()
            )));
        }
        let (mut rows, late) = self.keyed_rows(data, task)?;
        let mut wanted: Vec<Bytes> = Vec::new();
        for row in &mut rows {
            // A barrier forgets every expired write, so a waiting entry is a live one.
            row.present = matches!(task.entries.overlay.get(&row.key), Some(Some(_)));
            if !row.present {
                wanted.push(row.key.clone());
            }
        }
        wanted.sort_unstable();
        wanted.dedup();
        if !wanted.is_empty() {
            let refs: Vec<KeyRef<'_>> = wanted.iter().map(|key| KeyRef(key)).collect();
            let read = task.entries.handle.multi_get(&refs, LAST_COMMIT);
            let found = read.await?;
            if found.len() != wanted.len() {
                return Err(internal(format!(
                    "{} state values for {} keys",
                    found.len(),
                    wanted.len()
                )));
            }
            for row in rows.iter_mut().filter(|row| !row.present) {
                let value = wanted
                    .binary_search(&row.key)
                    .ok()
                    .and_then(|at| found.get(at)?.as_ref());
                if let Some(value) = value {
                    row.present = self.live(row, value, task.evicted_us)?;
                }
            }
        }
        task.cursor = Some(Cursor {
            num_rows: data.num_rows(),
            late,
            rows,
        });
        Ok(())
    }

    /// The writes of a row that passed: its entry, and its place in the expiry index.
    fn writes(&self, row: &KeyedRow) -> (Bytes, Option<Bytes>) {
        let DedupKind::WithinWatermark { delay_us } = self.spec.kind else {
            return (Bytes::from_static(&[NO_TTL]), None);
        };
        // Spark reads the time as a long: a NULL and a window are 0 to it.
        let window = self.spec.time.is_some_and(|time| time.window);
        let first_us = row.event_us.filter(|_| !window).unwrap_or(0);
        let expires_us = first_us.saturating_add(delay_us);
        (
            expiry_value(expires_us),
            Some(encode_window_key(row.group, expires_us, &row.norm_key)),
        )
    }

    fn drop_duplicates(&self, batch: &RecordBatch, task: &mut DedupTask) -> Result<OperatorOutput> {
        let cursor = task
            .cursor
            .as_ref()
            .filter(|cursor| cursor.num_rows == batch.num_rows())
            .ok_or_else(|| internal("a batch of a stream deduplication was not prefetched"))?;
        let mut seen: HashSet<&Bytes> = HashSet::new();
        let kept: Vec<&KeyedRow> = cursor
            .rows
            .iter()
            .filter(|row| !row.present && seen.insert(&row.key))
            .collect();
        let writes: Vec<_> = kept
            .iter()
            .map(|row| {
                let (value, index) = self.writes(row);
                (row.group, row.key.clone(), value, index)
            })
            .collect();
        let bytes: usize = writes
            .iter()
            .map(|(_, key, value, index)| {
                let index = index
                    .as_ref()
                    .map_or(0, |key| Overlay::entry_bytes(key, &Bytes::new()));
                Overlay::entry_bytes(key, value) + index
            })
            .sum();
        if task.memory.try_grow(bytes).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        let output = if kept.is_empty() {
            None
        } else if kept.len() == batch.num_rows() {
            Some(batch.clone())
        } else {
            let rows: UInt32Array = kept.iter().map(|row| row.row).collect();
            let columns = batch
                .columns()
                .iter()
                .map(|column| arrow_select::take::take(column, &rows, None))
                .collect::<std::result::Result<Vec<_>, _>>();
            let rows = columns.and_then(|columns| RecordBatch::try_new(batch.schema(), columns));
            Some(rows.map_err(|e| {
                internal(format!(
                    "a stream deduplication could not gather its rows: {e}"
                ))
            })?)
        };
        task.counters.late_rows += cursor.late;
        task.counters.duplicate_rows += (cursor.rows.len() - kept.len()) as u64;
        task.counters.stored_rows += kept.len() as u64;
        task.cursor = None;
        for (group, key, value, index_key) in writes {
            task.entries.overlay.put(key, value);
            if let (Some(index), Some(key)) = (&mut task.index, index_key) {
                index.overlay.put(key, Bytes::new());
            }
            task.held.insert(group);
        }
        Ok(OperatorOutput::NeedMoreInput(output.map(Batch::new)))
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut DedupTask) -> Result<EmitStep> {
        if task.cursor.is_some() {
            return Err(internal(
                "a barrier reached a stream deduplication inside a batch",
            ));
        }
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream deduplication in {:?}",
                frame.epoch.0, task.epoch
            )));
        }
        // Also at a watermark that did not move: rows of this epoch may have expired as they came.
        if self.evicts() && task.watermark.for_eviction_us != i64::MIN {
            task.evicted_us = task.evicted_us.max(task.watermark.for_eviction_us);
            task.forget_expired()?;
        }
        if frame.kind == BarrierKind::EpochOnly {
            task.settle_memory();
            return Ok(EmitStep::Done(None));
        }
        if task.evicted_us > task.deleted_us {
            task.delete_expired().await?;
            task.deleted_us = task.evicted_us;
        }
        // After the deletes: a key that came back after its entry expired is stored again.
        let mut snapshots = Vec::with_capacity(2);
        for table in std::iter::once(&mut task.entries).chain(&mut task.index) {
            table.overlay.drain_into(table.handle.as_mut());
            let commit = task.released.commit(table.handle.as_mut(), frame.epoch);
            snapshots.push(commit.await?);
        }
        task.held.clear();
        task.settle_memory();
        Ok(EmitStep::Done(Some(snapshots)))
    }
}

impl StreamStateOp for StreamDedup {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.spec.schema)
    }

    /// Spark asks whenever the watermark moved, also when no entry can leave
    /// (`BaseStreamingDeduplicateExec.shouldRunAnotherBatch`).
    fn no_data_epoch(&self) -> NoDataEpoch {
        NoDataEpoch::OnWatermarkAdvance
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
        batch: &Batch,
        local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        self.drop_duplicates(batch.data(), task_of(local)?)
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

    /// Nothing: the writes since the last checkpoint must stay readable, and are written out by the next one.
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}
