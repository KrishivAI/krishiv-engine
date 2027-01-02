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
//! With a state TTL ([`StreamDedupSpec::ttl`]) an entry that no watermark removes leaves when it expires, and a later
//! duplicate of its key passes again. Its age counts from the row that was stored: dropped duplicates write nothing and
//! do not extend it. A row whose entry would have expired already passes and is not remembered.
//!
//! Entries and index are states of the task's one instance, each in its own slot; an entry's value starts with the
//! no-TTL flag and the schema id, and an index entry has no value. Writes stay in the [`Overlay`] until a checkpoint
//! barrier commits them, so between checkpoints an evicted entry may still be in the committed state; `evicted_us`
//! tells it from a live one.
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
use krishiv_state::{KeyGroup, KeyRef, StateBackend, StateHandle, StateOperatorId, StateSlot};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, NoDataEpoch, WatermarkView};

use crate::columns::{event_times, key_column};
use crate::context::StreamTaskContext;
use crate::join::layout::{NULL_TIME, ROW_PREFIX_LEN};
use crate::join::overlay::Overlay;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, StatePlace, open_state};
use crate::ttl::buffered::{BufferedTtl, INDEX_KEY_BYTES, Keep, Write};
use crate::ttl::{TtlClock, TtlStart};

pub mod arrival;
pub mod lower;
#[cfg(test)]
mod tests;

/// Reads see the last committed state.
const LAST_COMMIT: EpochId = EpochId(u64::MAX);

/// Deletes waiting in the state handle before they are written out ahead of the commit.
const FLUSH_BYTES: usize = 8 << 20;

/// Expired index keys read before their entries are deleted: a scan borrows the handle that the deletes go to.
const EXPIRED_BYTES: usize = 1 << 20;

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
    /// The places of the operator's states ([`StreamDedup::state_names`]).
    pub layout: OperatorLayout,
    /// The snapshots to start from; empty for a new query.
    pub restore: Option<RestoreFrom>,
    /// The state TTL. Entries that a watermark removes do not use it.
    pub ttl: TtlStart,
}

/// The streaming deduplication operator.
#[derive(Debug)]
pub struct StreamDedup {
    spec: StreamDedupSpec,
    encoder: NormKeyEncoder,
    /// Whether entries are stored under their event time.
    time_keyed: bool,
    /// Where the entries are.
    entries: StatePlace,
    /// Where the expiry index is ([`DedupKind::WithinWatermark`] only).
    index: Option<StatePlace>,
}

/// One state of a task: where it is, and the writes since the last commit.
struct Table {
    place: StatePlace,
    overlay: Overlay,
}

/// What one task's deduplication did since it started: plain numbers that the driver reads and adds up.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DedupCounters {
    /// Rows at or before the late watermark.
    pub late_rows: u64,
    /// Rows whose key was already there.
    pub duplicate_rows: u64,
    /// Rows that passed and were stored. With a TTL a row can pass and not be stored.
    pub stored_rows: u64,
    /// Entries removed because their TTL ran out, counted at the checkpoint that removes them.
    pub expired_entries: u64,
}

/// One task's state.
struct DedupTask {
    /// The entries and their index.
    handle: Box<dyn StateHandle>,
    groups: Range<u32>,
    released: ReleasedThrough,
    memory: Reservation,
    epoch: Option<EpochId>,
    watermark: WatermarkView,
    /// The TTL of the entries, where no watermark removes them.
    ttl: Option<BufferedTtl>,
    /// The TTL clock's time in this epoch, as the epoch's record has it.
    now_us: i64,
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
    /// The key of its entry.
    key: Bytes,
    norm_key: Vec<u8>,
    event_us: Option<i64>,
    /// Whether a live entry holds the key.
    present: bool,
    /// When the entry there expires, live or not.
    expires_at_us: Option<i64>,
}

/// What a row that passed adds to the state.
enum RowWrite {
    /// An entry, and its place in the expiry index.
    Entry(Bytes, Bytes, Option<Bytes>),
    /// An entry under the TTL.
    Ttl(Write),
}

impl RowWrite {
    fn bytes(&self) -> usize {
        match self {
            Self::Entry(key, value, index) => {
                let index = index
                    .as_ref()
                    .map_or(0, |key| Overlay::entry_bytes(key, &Bytes::new()));
                Overlay::entry_bytes(key, value) + index
            }
            Self::Ttl(write) => write.bytes(),
        }
    }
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
fn entry_of(group: KeyGroup, entries: StateSlot, index_key: &[u8]) -> Result<Bytes> {
    let norm_key = index_key
        .get(ROW_PREFIX_LEN..)
        .ok_or_else(|| corrupt(format!("an expiry index key of {} bytes", index_key.len())))?;
    Ok(encode_key(group, entries, norm_key))
}

fn expiry_value(entries: StatePlace, expires_us: i64) -> Bytes {
    let mut value = entries.start_value(8);
    value.extend_from_slice(&expires_us.to_be_bytes());
    value.freeze()
}

fn expiry_of(entries: StatePlace, value: &[u8]) -> Result<i64> {
    let expires = <[u8; 8]>::try_from(entries.read_value(value)?).map_err(|_| {
        corrupt(format!(
            "a deduplication entry of {} bytes is not an expiry time",
            value.len()
        ))
    })?;
    Ok(i64::from_be_bytes(expires))
}

/// The name of the entries' state; the key format is part of it.
fn entries_name(encoder: &NormKeyEncoder, kind: DedupKind) -> String {
    encoder.state_name(match kind {
        DedupKind::Keys => "dedup_keys",
        DedupKind::WithinWatermark { .. } => "dedup_expiry",
    })
}

/// The name of the expiry index's state.
fn index_name(encoder: &NormKeyEncoder, kind: DedupKind) -> Option<String> {
    let expires = matches!(kind, DedupKind::WithinWatermark { .. });
    expires.then(|| encoder.state_name("dedup_expiry_index"))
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
            let entries = &mut self.entries;
            match &mut self.index {
                None => {
                    let (from, to) = entries.place.expired(group, self.evicted_us);
                    drop(entries.overlay.forget_range(&from, &to));
                }
                Some(index) => {
                    let (from, to) = index.place.expired(group, self.evicted_us);
                    for key in index.overlay.forget_range(&from, &to) {
                        let entry = entry_of(group, entries.place.slot, &key)?;
                        entries.overlay.forget(&entry);
                    }
                }
            }
        }
        Ok(())
    }

    /// Deletes the committed entries that expired by `evicted_us`.
    async fn delete_expired(&mut self) -> Result<()> {
        let entries = self.entries.place;
        let expiring = self.index.as_ref().map_or(entries, |index| index.place);
        for group in self.groups.clone() {
            let group = KeyGroup::new(group)
                .ok_or_else(|| internal(format!("key group {group} does not exist")))?;
            let (from, to) = expiring.expired(group, self.evicted_us);
            if self.index.is_none() {
                self.handle.delete_range(KeyRef(&from), KeyRef(&to));
                continue;
            }
            let (mut next, mut found) = (from.clone(), false);
            loop {
                let keys = self.expired_keys(&next, &to).await?;
                let Some(last) = keys.last() else { break };
                found = true;
                // The smallest key after the last one read.
                next = [&last[..], &[0]].concat().into();
                for key in &keys {
                    self.handle.delete(entry_of(group, entries.slot, key)?);
                }
                if self.handle.buffered_bytes() >= FLUSH_BYTES {
                    self.handle.flush().await?;
                }
            }
            if found {
                self.handle.delete_range(KeyRef(&from), KeyRef(&to));
            }
        }
        Ok(())
    }

    /// The first committed index keys of the range, up to [`EXPIRED_BYTES`] of them; none at its end.
    async fn expired_keys(&mut self, from: &[u8], to: &[u8]) -> Result<Vec<Bytes>> {
        let (mut keys, mut bytes) = (Vec::new(), 0);
        let mut expired = self
            .handle
            .scan_range(KeyRef(from), KeyRef(to), LAST_COMMIT);
        while let Some(entry) = expired.next().await {
            let (key, _) = entry?;
            bytes += key.len();
            keys.push(key);
            if bytes >= EXPIRED_BYTES {
                break;
            }
        }
        Ok(keys)
    }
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
        let encoder = NormKeyEncoder::new(&types)?;
        let entries = spec.layout.place(&entries_name(&encoder, spec.kind))?;
        let index = index_name(&encoder, spec.kind)
            .map(|name| spec.layout.place(&name))
            .transpose()?;
        Ok(Self {
            encoder,
            spec,
            time_keyed,
            entries,
            index,
        })
    }

    /// The names of the states of a deduplication on keys of the types `keys`, which its layout must place.
    ///
    /// # Errors
    /// A key type that has no key encoding.
    pub fn state_names(keys: &[DataType], kind: DedupKind) -> Result<Vec<String>> {
        let encoder = NormKeyEncoder::new(keys)?;
        let entries = entries_name(&encoder, kind);
        Ok(std::iter::once(entries)
            .chain(index_name(&encoder, kind))
            .collect())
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

    /// The clock of the TTL that applies to the entries.
    fn ttl_clock(&self) -> Option<TtlClock> {
        let ttl = self.spec.ttl.ttl.filter(|_| !self.evicts());
        ttl.map(|ttl| ttl.clock)
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<DedupTask> {
        let spec = &self.spec;
        let backend = spec.backend.as_ref();
        let mut handle = open_state(
            backend,
            ctx,
            spec.operator,
            &spec.layout,
            spec.restore.as_ref(),
        )
        .await?;
        let ttl = if self.evicts() {
            None
        } else {
            let (groups, place) = (&ctx.key_groups, self.entries);
            Some(BufferedTtl::open(handle.as_mut(), place, groups, spec.ttl).await?)
        };
        let table = |place| Table {
            place,
            overlay: Overlay::default(),
        };
        Ok(DedupTask {
            handle,
            groups: ctx.key_groups.clone(),
            released: ctx.released.clone(),
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
            ttl,
            now_us: i64::MIN,
            evicted_us: i64::MIN,
            deleted_us: i64::MIN,
            entries: table(self.entries),
            index: self.index.map(table),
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
        let name = entries_name(&self.encoder, self.spec.kind);
        let ttl_bytes = self.ttl_clock().map_or(0, |_| INDEX_KEY_BYTES);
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
                    encode_window_key(group, self.entries.slot, time, &norm_key)
                }
                DedupKind::WithinWatermark { .. } => {
                    encode_key(group, self.entries.slot, &norm_key)
                }
            };
            // The index key is the longest one.
            let longest = ROW_PREFIX_LEN + norm_key.len() + ttl_bytes;
            check_state_key_len(longest, self.spec.operator.0, &name)?;
            rows.push(KeyedRow {
                row,
                group,
                key,
                norm_key,
                event_us,
                present: false,
                expires_at_us: None,
            });
        }
        Ok((rows, late))
    }

    /// Whether the committed value of `row`'s key is an entry that was not evicted.
    fn live(&self, row: &KeyedRow, value: &[u8], evicted_us: i64) -> Result<bool> {
        let until = match self.spec.kind {
            DedupKind::Keys if !self.entries.read_value(value)?.is_empty() => {
                return Err(corrupt(format!(
                    "a deduplication key with a value of {} bytes",
                    value.len()
                )));
            }
            DedupKind::Keys => row
                .event_us
                .filter(|_| self.time_keyed)
                .unwrap_or(NULL_TIME),
            DedupKind::WithinWatermark { .. } => expiry_of(self.entries, value)?,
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
            match task.entries.overlay.get(&row.key) {
                None => wanted.push(row.key.clone()),
                Some(None) => {}
                Some(Some(value)) => match &task.ttl {
                    Some(ttl) => {
                        let entry = ttl.waiting(value)?;
                        row.present = ttl.live(&entry, task.now_us);
                        row.expires_at_us = entry.expires_at_us;
                    }
                    // A barrier forgets every evicted write, so a waiting entry is a live one.
                    None => row.present = true,
                },
            }
        }
        wanted.sort_unstable();
        wanted.dedup();
        if !wanted.is_empty() {
            let refs: Vec<KeyRef<'_>> = wanted.iter().map(|key| KeyRef(key)).collect();
            let read = task.handle.multi_get(&refs, LAST_COMMIT);
            let found = read.await?;
            if found.len() != wanted.len() {
                return Err(internal(format!(
                    "{} state values for {} keys",
                    found.len(),
                    wanted.len()
                )));
            }
            for row in &mut rows {
                // Only the keys without a waiting write are in `wanted`.
                let value = wanted
                    .binary_search(&row.key)
                    .ok()
                    .and_then(|at| found.get(at)?.as_ref());
                let Some(value) = value else { continue };
                if let Some(ttl) = &task.ttl {
                    let entry = ttl.stored(value)?;
                    if !entry.payload.is_empty() {
                        return Err(corrupt(format!(
                            "a deduplication key with a value of {} bytes",
                            value.len()
                        )));
                    }
                    row.present = ttl.live(&entry, task.now_us);
                    row.expires_at_us = entry.expires_at_us;
                } else {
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
        let (DedupKind::WithinWatermark { delay_us }, Some(index)) = (self.spec.kind, self.index)
        else {
            return (self.entries.start_value(0).freeze(), None);
        };
        // Spark reads the time as a long: a NULL and a window are 0 to it.
        let window = self.spec.time.is_some_and(|time| time.window);
        let first_us = row.event_us.filter(|_| !window).unwrap_or(0);
        let expires_us = first_us.saturating_add(delay_us);
        (
            expiry_value(self.entries, expires_us),
            Some(encode_window_key(
                row.group,
                index.slot,
                expires_us,
                &row.norm_key,
            )),
        )
    }

    fn drop_duplicates(&self, batch: &RecordBatch, task: &mut DedupTask) -> Result<OperatorOutput> {
        let cursor = task
            .cursor
            .as_ref()
            .filter(|cursor| cursor.num_rows == batch.num_rows())
            .ok_or_else(|| internal("a batch of a stream deduplication was not prefetched"))?;
        // The keys stored by this batch: a row that expired as it came does not hide the next one of its key.
        let mut stored: HashSet<&Bytes> = HashSet::new();
        let mut kept: Vec<&KeyedRow> = Vec::new();
        let mut writes: Vec<(KeyGroup, RowWrite)> = Vec::new();
        for row in &cursor.rows {
            if row.present || stored.contains(&row.key) {
                continue;
            }
            kept.push(row);
            let Some(ttl) = &task.ttl else {
                stored.insert(&row.key);
                let (value, index) = self.writes(row);
                writes.push((row.group, RowWrite::Entry(row.key.clone(), value, index)));
                continue;
            };
            let base_us = ttl.base_us(row.event_us, task.now_us);
            let keep = ttl.keep(base_us, row.expires_at_us, task.now_us);
            if keep != Keep::Not {
                stored.insert(&row.key);
            } else if row.expires_at_us.is_none() {
                // Nothing is there to delete.
                continue;
            }
            let value = ttl.start_value(keep, 0).freeze();
            let write = ttl.write(row.key.clone(), value, keep, row.expires_at_us);
            writes.push((row.group, RowWrite::Ttl(write)));
        }
        let bytes: usize = writes.iter().map(|(_, write)| write.bytes()).sum();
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
        task.counters.stored_rows += stored.len() as u64;
        task.cursor = None;
        for (group, write) in writes {
            match write {
                RowWrite::Entry(key, value, index_key) => {
                    task.entries.overlay.put(key, value);
                    if let (Some(index), Some(key)) = (&mut task.index, index_key) {
                        index.overlay.put(key, Bytes::new());
                    }
                }
                RowWrite::Ttl(write) => {
                    if let Some(ttl) = &mut task.ttl {
                        ttl.apply(write, &mut task.entries.overlay)?;
                    }
                }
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
        if let Some(ttl) = &mut task.ttl {
            let overlay = &mut task.entries.overlay;
            let sweep = ttl.sweep(task.handle.as_mut(), overlay, &task.groups, task.now_us);
            task.counters.expired_entries += sweep.await?;
        }
        // After the deletes: a key that came back after its entry expired is stored again.
        for table in std::iter::once(&mut task.entries).chain(&mut task.index) {
            table.overlay.drain_into(task.handle.as_mut());
        }
        let commit = task.released.commit(task.handle.as_mut(), frame.epoch);
        let snapshots = vec![commit.await?];
        if let Some(ttl) = &mut task.ttl {
            ttl.committed();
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
    /// (`BaseStreamingDeduplicateExec.shouldRunAnotherBatch`). On the processing clock of a TTL, entries must expire
    /// in a stream whose watermark stands still too.
    fn no_data_epoch(&self) -> NoDataEpoch {
        match self.ttl_clock() {
            Some(TtlClock::Processing) => NoDataEpoch::Always,
            Some(TtlClock::Event) | None => NoDataEpoch::OnWatermarkAdvance,
        }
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
                    if let Some(ttl) = &task.ttl {
                        task.now_us = ttl.now_us(epoch);
                    }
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
