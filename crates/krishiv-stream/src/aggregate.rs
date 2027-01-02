// SPDX-License-Identifier: Apache-2.0
//! `StreamAggregate`: a grouped or global aggregate of a stream, in append, update and complete mode.
//!
//! One state row a group, the grouping keys as they first arrived and the aggregates' partial states, under the
//! `norm v1` bytes of the keys. A batch is aggregated on its own and its partial states are folded into the stored
//! ones, so a sum of floating point numbers adds in Spark's order: the stored sum, then the batch's own.
//!
//! A batch emits nothing. The barrier does: in update mode the groups the epoch touched, whether or not their result
//! changed, in complete mode every group. An aggregate without grouping keys has its one group, on the task that owns
//! the empty key's key group, before any row arrives (`count` 0, the other aggregates `NULL`). Every epoch touches it,
//! also one without rows.
//!
//! # Event time
//! When a grouping key is an event time or a window over one ([`StreamAggregateTime`]), the state key starts with that
//! time, so the groups a watermark closed are one range per key group. In append and update mode a row at or below the
//! late-event watermark is dropped before it is looked up, and the barrier evicts the groups at or below the eviction
//! watermark: append mode emits them, once, and nothing else; update mode emits what the epoch touched first and says
//! nothing of the eviction. Complete mode drops and evicts nothing. A NULL time is never late and never leaves.
//!
//! # State TTL
//! Without an event time in the key and without a state TTL the state grows with the number of groups. With a TTL
//! ([`StreamAggregateSpec::ttl`], update mode only) a group leaves when it expires, and a later row of its keys starts a
//! fresh group. Its age counts from the newest event time of its rows, or from its last update. A group is never
//! forgotten inside an epoch: the rows an epoch brings for it are one result, in however many batches they come and
//! however old they are. The one group of an aggregate without grouping keys does not expire, and a TTL has no effect
//! where a watermark closes the groups.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Bound, Range};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, InternalError, KrishivError, KrishivStateTtlCompleteMode,
    KrishivStateTtlNeedsWatermark, KrishivUnsupportedFeature,
};
use krishiv_exec::aggregate::AggregateSpec;
use krishiv_exec::aggregate::keyed_state::KeyedAggregate;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::rows::norm_key::{NormKeyEncoder, check_state_key_len};
use krishiv_exec::rows::row_value::{decode_rows, encode_row};
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_kernels::hash::routing::EMPTY_KEY_GROUP;
use krishiv_memory::Reservation;
use krishiv_state::key::{
    encode_key, encode_window_key, key_group_of, ordered_i64, slot_end, slot_start,
};
use krishiv_state::{KeyGroup, KeyRef, StateBackend, StateHandle, StateOperatorId};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, NoDataEpoch, WatermarkView};

use crate::columns::{event_times, key_column, times_of};
use crate::context::StreamTaskContext;
use crate::join::layout::{NULL_TIME, ROW_PREFIX_LEN};
use crate::join::overlay::{Overlay, Span};
use crate::late::memory::{check_measured, new_bytes, split_bytes};
use crate::late::{EventTimeColumn, LateSplit, late_split_within};
use crate::late_rows::LateRows;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, StatePlace, open_state};
use crate::ttl::buffered::{BufferedTtl, INDEX_KEY_BYTES, Write, entries_end};
use crate::ttl::{TtlClock, TtlStart};

pub mod incremental;
pub mod lower;

/// The read epoch of an operator's own lookups: everything committed.
const LAST_COMMIT: EpochId = EpochId(u64::MAX);

/// The state's name, before what the encoding of the keys adds.
const STATE_NAME: &str = "agg";

/// The rows whose groups one state read of a prefetch looks up.
const PREFETCH_ROWS: usize = 1_024;

/// The most groups one step of a barrier emits.
const OUTPUT_ROWS: usize = 8_192;

/// The state bytes after which one step of a barrier stops.
const STEP_BYTES: usize = 1 << 20;

/// What a touched group's key costs in the set of touched groups; its bytes are the overlay's.
const TOUCHED_BYTES: usize = 64;

/// The place of `end` in the struct of a window.
const WINDOW_END: usize = 1;

/// What a barrier emits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamAggregateOutput {
    /// The groups the watermark closed, once each. Needs a [`StreamAggregateTime`].
    Append,
    /// The groups the epoch touched.
    Update,
    /// Every group.
    Complete,
}

/// The grouping key that says when a group is closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamAggregateTime {
    /// Its place among the grouping keys.
    pub key: usize,
    /// Whether the key is a window (`struct<start, end>`), whose end is the time.
    pub window: bool,
}

/// What a [`StreamAggregate`] is made from.
#[derive(Debug, Clone)]
pub struct StreamAggregateSpec {
    /// The operator's id, which names its state.
    pub operator: StateOperatorId,
    /// The aggregate, with final output.
    pub aggregate: AggregateSpec,
    /// The types of the grouping keys, in the order of `aggregate.group_by`.
    pub key_types: Vec<DataType>,
    /// The event time among the grouping keys, if there is one. It decides the layout of the state in every mode.
    pub time: Option<StreamAggregateTime>,
    /// What a barrier emits.
    pub output: StreamAggregateOutput,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The slots of the operator's states.
    pub layout: OperatorLayout,
    /// The snapshots of the checkpoint the query starts from; empty for a new query.
    pub restore: Option<RestoreFrom>,
    /// The input column with the event time; a TTL of the event clock needs it.
    pub event_time: Option<usize>,
    /// The state TTL. An aggregate without grouping keys does not use it.
    pub ttl: TtlStart,
}

/// The streaming aggregate operator.
#[derive(Debug)]
pub struct StreamAggregate {
    spec: StreamAggregateSpec,
    keyed: KeyedAggregate,
    encoder: NormKeyEncoder,
    place: StatePlace,
}

/// One task's state.
struct Task {
    groups: Range<u32>,
    handle: Box<dyn StateHandle>,
    released: ReleasedThrough,
    /// The state rows written since the last checkpoint.
    overlay: Overlay,
    /// Holds the bytes of `overlay` and `touched`.
    memory: Reservation,
    /// Holds what one step needs while it runs.
    scratch: Scratch,
    epoch: Option<EpochId>,
    cursor: Option<Cursor>,
    /// Holds the bytes of `cursor` and `split`.
    pinned: Reservation,
    /// The first row of the batch the next prefetch reads.
    resume: usize,
    /// The batch being read without its late rows, and those; `None` when nothing in it was late. Made with its first
    /// slice and kept until its last one is processed.
    split: Option<(Batch, LateRows)>,
    /// The bytes of `split`, without those it shares with the batch it came from.
    split_bytes: usize,
    /// The bytes the pool refused for a `split` not made yet, else 0: `process` asks for them and takes no row, and the
    /// next prefetch makes it.
    unsplit_bytes: usize,
    /// The groups the epoch touched; their state rows are in `overlay`, which only a checkpoint empties.
    touched: BTreeSet<Bytes>,
    ttl: BufferedTtl,
    /// The TTL clock's time in this epoch, as the epoch's record has it.
    now_us: i64,
    expired_groups: u64,
    /// What is late and what is closed, as the epoch or the last watermark said.
    watermark: WatermarkView,
    /// Every group at or below this time is gone, `i64::MIN` before the first eviction of this run.
    evicted_us: i64,
    /// What `evicted_us` was before the barrier that is emitting: the committed groups up to here were emitted.
    emitted_us: i64,
    /// The committed groups at or below this time are deleted in the state too.
    deleted_us: i64,
    /// The late rows dropped since the driver last took them.
    late: Vec<LateRows>,
    emission: Option<Emission>,
}

/// A prefetched batch.
struct Cursor {
    /// The rows of the batch as it came, by which a retry is known.
    num_rows: usize,
    /// The rows of the batch, without the late ones, this slice holds; the next slice starts at `end`.
    start: usize,
    end: usize,
    /// The bytes of `found`.
    bytes: usize,
    /// The committed state rows of the batch's groups that `overlay` does not hold.
    found: BTreeMap<Bytes, Option<Bytes>>,
    /// The newest event time of each group's rows in the slice, under a TTL of the event clock.
    newest_us: BTreeMap<Bytes, i64>,
}

/// What a batch is folded into.
struct Groups<'a> {
    owned: &'a Range<u32>,
    overlay: &'a Overlay,
    touched: &'a BTreeSet<Bytes>,
    ttl: &'a BufferedTtl,
    now_us: i64,
}

/// How far a barrier has emitted.
enum Emission {
    /// The last touched group emitted.
    Update(Option<Bytes>),
    /// The key group being read, and the key to go on from inside it: every group in complete mode, those the
    /// watermark closed in append mode.
    Scan(u32, Option<Bytes>),
}

/// The memory of one step.
struct Scratch {
    memory: Reservation,
    /// The bytes the last refused request lacked.
    refused: usize,
}

impl Scratch {
    /// Raises the held bytes to `total`; `false` when the pool refuses.
    fn hold(&mut self, total: usize) -> bool {
        let more = total.saturating_sub(self.memory.size());
        if more == 0 || self.memory.try_grow(more).is_ok() {
            return true;
        }
        self.refused = more;
        false
    }

    fn release(&mut self) {
        self.memory.shrink(self.memory.size());
    }
}

impl Task {
    fn settle_memory(&mut self) {
        let held = self.overlay.held_bytes() + self.touched.len() * TOUCHED_BYTES;
        self.memory.shrink(self.memory.size().saturating_sub(held));
    }

    fn owns_empty_key(&self) -> bool {
        self.groups.contains(&EMPTY_KEY_GROUP)
    }

    /// Whether the group at the timed state key `key` is evicted: what the state still holds of it is not to be read.
    fn is_evicted(&self, key: &[u8]) -> bool {
        self.evicted_us != i64::MIN
            && (key.get(ROW_PREFIX_LEN - 8..ROW_PREFIX_LEN))
                .is_some_and(|time| time <= ordered_i64(self.evicted_us).as_slice())
    }

    /// Drops the waiting writes of the evicted groups.
    fn forget_evicted(&mut self, place: StatePlace) -> Result<()> {
        if self.evicted_us == i64::MIN || self.overlay.is_empty() {
            return Ok(());
        }
        for group in self.groups.clone() {
            let (from, to) = place.expired(key_group(group)?, self.evicted_us);
            self.overlay.forget_range(&from, &to);
        }
        Ok(())
    }

    /// Deletes the evicted groups the state still holds. Before the overlay is written: a key deleted here may be put
    /// again by it.
    fn delete_evicted(&mut self, place: StatePlace) -> Result<()> {
        if self.evicted_us <= self.deleted_us {
            return Ok(());
        }
        for group in self.groups.clone() {
            let (from, to) = place.expired(key_group(group)?, self.evicted_us);
            self.handle.delete_range(KeyRef(&from), KeyRef(&to));
        }
        self.deleted_us = self.evicted_us;
        Ok(())
    }
}

/// [`StreamAggregate::state_name`] before what the encoding of the keys adds.
fn base_name(key_types: &[DataType], time: Option<StreamAggregateTime>) -> String {
    let Some(time) = time else {
        return STATE_NAME.to_owned();
    };
    let end = match key_types.get(time.key) {
        // The first one of the name, as `times_of` reads it.
        Some(DataType::Struct(window)) if time.window => {
            (window.fields().iter()).position(|field| field.name() == "end")
        }
        _ => None,
    };
    match end {
        Some(end) if end != WINDOW_END => format!("wagg{}e{end}", time.key),
        _ => format!("wagg{}", time.key),
    }
}

impl StreamAggregate {
    /// Checks `spec` and makes the operator.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the spec contradicts itself, or a grouping key's type has no state key.
    /// `KRISHIV_STATE_TTL_COMPLETE_MODE` and `KRISHIV_STATE_TTL_NEEDS_WATERMARK` for a TTL that complete mode or an input
    /// without an event time cannot have.
    pub fn new(spec: StreamAggregateSpec) -> Result<Self> {
        if spec.key_types.len() != spec.aggregate.group_by.len() {
            return Err(internal(format!(
                "a stream aggregate has {} grouping keys and {} key types",
                spec.aggregate.group_by.len(),
                spec.key_types.len()
            )));
        }
        let timed = match spec.time {
            Some(time) => time.key < spec.key_types.len(),
            None => spec.output != StreamAggregateOutput::Append,
        };
        if !timed {
            return Err(internal(format!(
                "a stream aggregate of {} grouping keys in {:?} mode has the event time {:?}",
                spec.key_types.len(),
                spec.output,
                spec.time
            )));
        }
        let keyed = KeyedAggregate::new(spec.aggregate.clone())?;
        let encoder = NormKeyEncoder::new(&spec.key_types)?;
        // `KeyedAggregate` groups by the keys' bytes: two keys the state holds as one would overwrite each other.
        if encoder.collated() || spec.aggregate.unsorted_map_keys_from < spec.key_types.len() {
            return Err(KrishivUnsupportedFeature {
                feature:
                    "a streaming aggregate grouped by a collated key or by a map with unsorted keys"
                        .to_owned(),
            }
            .into());
        }
        let base = base_name(&spec.key_types, spec.time);
        let place = spec.layout.place(&encoder.state_name(&base))?;
        let op = Self {
            spec,
            keyed,
            encoder,
            place,
        };
        match op.ttl_clock() {
            Some(_) if op.spec.output == StreamAggregateOutput::Complete => {
                Err(KrishivStateTtlCompleteMode {}.into())
            }
            Some(TtlClock::Event) if op.spec.event_time.is_none() => {
                Err(KrishivStateTtlNeedsWatermark {}.into())
            }
            _ => Ok(op),
        }
    }

    /// How many groups the task that owns `local` removed because their TTL ran out, counted at the checkpoint that
    /// removes them.
    ///
    /// # Errors
    /// An internal error when `local` is another operator's.
    pub fn expired_groups(&self, local: &mut LocalState) -> Result<u64> {
        Ok(task_of(local)?.expired_groups)
    }

    /// The TTLs that apply to the groups: none where a watermark closes them, nor to the one group without keys.
    fn ttl_start(&self) -> TtlStart {
        if self.spec.key_types.is_empty() || self.evicts().is_some() {
            TtlStart::default()
        } else {
            self.spec.ttl
        }
    }

    /// The clock of the TTL that applies to the groups.
    fn ttl_clock(&self) -> Option<TtlClock> {
        self.ttl_start().ttl.map(|ttl| ttl.clock)
    }

    /// The name of the aggregate's only state, grouped by keys of `key_types` of which `time` is the event time: in its
    /// layout, and in the operator descriptor a plan declares for it, since a restart finds the state by the declared
    /// name.
    ///
    /// A key that starts with an event time has a name of its own, which holds the time's place among the grouping keys
    /// (`wagg0` for the first): its bytes are laid out differently. A user's struct may have its `end` elsewhere than
    /// second, where a window has it: the name then holds that place too (`wagg0e0`), since the schema check of a
    /// restart does not look at the names of a key's fields. A restart with another layout is refused by the name
    /// ([`crate::plan_check`]).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a key's type has no state key.
    pub fn state_name(key_types: &[DataType], time: Option<StreamAggregateTime>) -> Result<String> {
        Ok(NormKeyEncoder::new(key_types)?.state_name(&base_name(key_types, time)))
    }

    fn name(&self) -> String {
        let base = base_name(&self.spec.key_types, self.spec.time);
        self.encoder.state_name(&base)
    }

    /// The event time whose watermark drops rows and evicts groups; `None` in complete mode, which keeps them all.
    fn evicts(&self) -> Option<StreamAggregateTime> {
        (self.spec.time).filter(|_| self.spec.output != StreamAggregateOutput::Complete)
    }

    /// Sets `task.split` for `batch`, whose first slice is next. Unless every row is late both parts are copies, so
    /// their memory is taken first, and what they took beyond that before anything else happens; `false` when the pool
    /// refuses either, with the bytes in `task.unsplit_bytes` and no copy left.
    fn split_late(&self, batch: &Batch, task: &mut Task) -> Result<bool> {
        (task.split, task.split_bytes, task.unsplit_bytes) = (None, 0, 0);
        let Some(time) = self.evicts() else {
            return Ok(true);
        };
        let view = task.watermark;
        let column = (self.spec.aggregate.group_by.get(time.key))
            .ok_or_else(|| internal("the event time of a stream aggregate is no grouping key"))?;
        let column = if time.window {
            EventTimeColumn::WindowEnd(*column)
        } else {
            EventTimeColumn::Timestamp(*column)
        };
        check_measured(&batch.schema())?;
        let bytes = split_bytes(batch);
        let missing = bytes.saturating_sub(task.pinned.size());
        let split = late_split_within(batch, view, column, || {
            task.pinned.try_grow(missing).is_ok()
        })?;
        let Some(LateSplit { kept, late }) = split else {
            task.unsplit_bytes = bytes;
            return Ok(false);
        };
        if let Some(late) = late {
            // A part with every row shares them with the batch.
            let bytes = match kept.num_rows() {
                0 => 0,
                _ => new_bytes([&kept, &late], batch),
            };
            let held = task.pinned.size();
            if (task.pinned.try_grow(bytes.saturating_sub(held))).is_err() {
                // The next try asks for less than it then holds.
                task.unsplit_bytes = bytes;
                return Ok(false);
            }
            task.pinned.shrink(held.saturating_sub(bytes));
            task.split_bytes = bytes;
            let rows = LateRows {
                operator: self.spec.operator.0,
                rows: late.num_rows() as u64,
                batch: Some(late),
                watermark_us: view.for_late_events_us,
            };
            task.split = Some((kept, rows));
        }
        Ok(true)
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<Task> {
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
        let ttl = BufferedTtl::open(
            handle.as_mut(),
            self.place,
            &ctx.key_groups,
            self.ttl_start(),
        )
        .await?;
        Ok(Task {
            groups: ctx.key_groups.clone(),
            handle,
            released: ctx.released.clone(),
            overlay: Overlay::default(),
            memory: ctx.exec.consumer().reservation(),
            scratch: Scratch {
                memory: ctx.exec.consumer().reservation(),
                refused: 0,
            },
            epoch: None,
            cursor: None,
            pinned: ctx.exec.consumer().reservation(),
            resume: 0,
            split: None,
            split_bytes: 0,
            unsplit_bytes: 0,
            touched: BTreeSet::new(),
            ttl,
            now_us: i64::MIN,
            expired_groups: 0,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
            evicted_us: i64::MIN,
            emitted_us: i64::MIN,
            deleted_us: i64::MIN,
            late: Vec::new(),
            emission: None,
        })
    }

    /// The state key of each of the `num_rows` rows of the grouping keys `columns`.
    fn state_keys(
        &self,
        columns: &[ArrayRef],
        num_rows: usize,
        groups: &Range<u32>,
    ) -> Result<Vec<Bytes>> {
        let name = self.name();
        let norm = self.encoder.encode(columns, num_rows)?;
        let key_groups = self.encoder.key_groups(columns, num_rows)?;
        let ttl_bytes = self.ttl_clock().map_or(0, |_| INDEX_KEY_BYTES);
        let times = match self.spec.time {
            None => None,
            Some(time) => {
                let column = (columns.get(time.key)).ok_or_else(|| {
                    internal("the event time of a stream aggregate is no grouping key")
                })?;
                Some(times_of(column, time.window)?)
            }
        };
        norm.iter()
            .zip(key_groups)
            .enumerate()
            .map(|(row, (norm, group))| {
                let group = u32::from(group);
                if !groups.contains(&group) {
                    return Err(internal(format!(
                        "a row of key group {group} reached the wrong stream aggregate task"
                    )));
                }
                let key = match &times {
                    None => encode_key(key_group(group)?, self.place.slot, norm),
                    Some(times) => {
                        // The last real time stays apart from NULL's.
                        let time = (times.get(row).copied().flatten())
                            .map_or(NULL_TIME, |time| time.min(NULL_TIME - 1));
                        encode_window_key(key_group(group)?, self.place.slot, time, norm)
                    }
                };
                check_state_key_len(key.len() + ttl_bytes, self.spec.operator.0, &name)?;
                Ok(key)
            })
            .collect()
    }

    /// Reads the state rows of the groups of the next rows of `batch`, until they hold `budget` bytes.
    async fn look_up(&self, batch: &Batch, budget: usize, task: &mut Task) -> Result<PrefetchStep> {
        if task.epoch.is_none() {
            return Err(internal(
                "a batch reached a stream aggregate before its epoch",
            ));
        }
        if !batch.is_unweighted() {
            return Err(internal("a stream aggregate reads append-only input"));
        }
        let data = batch.data();
        let input = &self.spec.aggregate.input;
        if data.num_columns() != input.fields().len() {
            return Err(internal(format!(
                "a stream aggregate of {} columns was given {}",
                input.fields().len(),
                data.num_columns()
            )));
        }
        let arrived = batch.num_rows();
        if task.resume == 0 && !self.split_late(batch, task)? {
            // `process` gets the memory, then the driver comes back here with the same batch.
            return Ok(PrefetchStep::More);
        }
        let kept = task.split.as_ref().map(|(kept, _)| kept.clone());
        let batch = kept.as_ref().unwrap_or(batch);
        let data = batch.data();
        let num_rows = batch.num_rows();
        let keys = if self.spec.key_types.is_empty() {
            if num_rows == 0 && !task.owns_empty_key() {
                Vec::new()
            } else {
                self.state_keys(&[], 1, &task.groups)?
            }
        } else {
            let columns = (self.spec.aggregate.group_by.iter())
                .map(|&ordinal| key_column(data, ordinal, None))
                .collect::<Result<Vec<_>>>()?;
            self.state_keys(&columns, num_rows, &task.groups)?
        };
        // Without grouping keys one state key stands for every row.
        let chunk = if self.spec.key_types.is_empty() {
            1
        } else {
            PREFETCH_ROWS
        };
        let times = match (self.ttl_clock(), self.spec.event_time) {
            (Some(TtlClock::Event), Some(ordinal)) => event_times(data, ordinal, false)?,
            _ => Vec::new(),
        };
        let start = task.resume;
        let mut end = start;
        let mut newest_us = BTreeMap::new();
        let mut found = BTreeMap::new();
        let mut bytes = 0;
        for rows in keys.get(start..).unwrap_or_default().chunks(chunk) {
            for (key, &time) in rows.iter().zip(times.get(end..).unwrap_or_default()) {
                let base_us = task.ttl.base_us(time, task.now_us);
                if let Some(newest) = newest_us.get_mut(key) {
                    *newest = base_us.max(*newest);
                } else {
                    bytes += key.len() + TOUCHED_BYTES;
                    newest_us.insert(key.clone(), base_us);
                }
            }
            end += rows.len();
            let wanted: BTreeSet<Bytes> = (rows.iter())
                .filter(|key| task.overlay.get(key).is_none() && !found.contains_key(*key))
                .cloned()
                .collect();
            for (key, value) in read(task.handle.as_mut(), wanted).await? {
                let value = value.filter(|_| self.spec.time.is_none() || !task.is_evicted(&key));
                bytes += key.len() + value.as_ref().map_or(0, Bytes::len) + TOUCHED_BYTES;
                found.insert(key, value);
            }
            if bytes >= budget {
                break;
            }
        }
        if self.spec.key_types.is_empty() || end >= num_rows {
            end = num_rows;
        }
        // What was found is kept on a refusal: the driver holds the reservation `budget` came from until the slice is
        // processed, and does not read it again. `process` refuses until these bytes are charged as well.
        let (held, wanted) = (task.pinned.size(), bytes + task.split_bytes);
        task.pinned.shrink(held.saturating_sub(wanted));
        let _refused = task.pinned.try_grow(wanted.saturating_sub(held));
        task.cursor = Some(Cursor {
            num_rows: arrived,
            start,
            end,
            bytes,
            found,
            newest_us,
        });
        Ok(if end < num_rows {
            PrefetchStep::More
        } else {
            PrefetchStep::Ready
        })
    }

    /// Folds the prefetched `batch` into the state rows of its groups.
    fn fold(&self, batch: &Batch, task: &mut Task) -> Result<OperatorOutput> {
        if task.unsplit_bytes > 0 {
            let missing = task.unsplit_bytes.saturating_sub(task.pinned.size());
            if task.pinned.try_grow(missing).is_err() {
                return Ok(OperatorOutput::NeedMemory { bytes: missing });
            }
            // Held for the split the next prefetch makes.
            task.unsplit_bytes = 0;
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        let cursor = (task.cursor.as_ref())
            .filter(|cursor| cursor.num_rows == batch.num_rows())
            .ok_or_else(|| internal("a batch of a stream aggregate was not prefetched"))?;
        if self.spec.key_types.is_empty() && !task.groups.contains(&EMPTY_KEY_GROUP) {
            // An empty batch: `look_up` refused any other.
            task.cursor = None;
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        let missing = (cursor.bytes + task.split_bytes).saturating_sub(task.pinned.size());
        if task.pinned.try_grow(missing).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes: missing });
        }
        let end = cursor.end;
        let batch = (task.split.as_ref()).map_or(batch, |(kept, _)| kept);
        let num_rows = batch.num_rows();
        let slice;
        let part = if cursor.start == 0 && end == batch.num_rows() {
            batch
        } else {
            let length = end.saturating_sub(cursor.start);
            slice = Batch::new(batch.data().slice(cursor.start, length));
            &slice
        };
        let groups = Groups {
            owned: &task.groups,
            overlay: &task.overlay,
            touched: &task.touched,
            ttl: &task.ttl,
            now_us: task.now_us,
        };
        let folded = self.fold_rows(part, cursor, &groups, &mut task.scratch);
        let Some(writes) = folded? else {
            return Ok(OperatorOutput::NeedMemory {
                bytes: task.scratch.refused,
            });
        };
        let bytes = (writes.iter())
            .map(|write| write.bytes() + TOUCHED_BYTES)
            .sum();
        if task.memory.try_grow(bytes).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        task.cursor = None;
        task.resume = if end < num_rows { end } else { 0 };
        // Counted once a batch, with its last slice.
        if task.resume == 0 {
            (task.late).extend(task.split.take().map(|(_, late)| late));
            task.split_bytes = 0;
        }
        (task.pinned).shrink(task.pinned.size().saturating_sub(task.split_bytes));
        for write in writes {
            task.touched.insert(write.key().clone());
            task.ttl.apply(write, &mut task.overlay)?;
        }
        task.settle_memory();
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    /// The writes of the groups of `batch`; `None` when `scratch` was refused.
    fn fold_rows(
        &self,
        batch: &Batch,
        cursor: &Cursor,
        groups: &Groups<'_>,
        scratch: &mut Scratch,
    ) -> Result<Option<Vec<Write>>> {
        let Some(new) = (self.keyed).partial(batch, &mut |total| scratch.hold(total))? else {
            return Ok(None);
        };
        if new.num_rows() == 0 {
            return Ok(Some(Vec::new()));
        }
        let (ttl, now_us) = (groups.ttl, groups.now_us);
        let columns = &new.columns()[..self.keyed.keys()];
        let keys = self.state_keys(columns, new.num_rows(), groups.owned)?;
        let mut stored = Vec::new();
        // The expiry of each group's entry as it is, live or not.
        let mut expiries = Vec::with_capacity(keys.len());
        for key in &keys {
            let entry = match groups.overlay.get(key) {
                Some(value) => value.map(|value| ttl.waiting(value)),
                None => (cursor.found.get(key))
                    .ok_or_else(|| internal("a group of a stream aggregate was not looked up"))?
                    .as_ref()
                    .map(|value| ttl.stored(value)),
            };
            let entry = entry.transpose()?;
            expiries.push(entry.and_then(|entry| entry.expires_at_us));
            // What this epoch wrote is part of its result, expired or not.
            stored.extend(
                entry
                    .filter(|entry| ttl.live(entry, now_us) || groups.touched.contains(key))
                    .map(|entry| (key, entry.payload)),
            );
        }
        let held = new.get_array_memory_size();
        let Some(stored) = self.decode(&stored, held, scratch)? else {
            return Ok(None);
        };
        let held = held + stored.get_array_memory_size();
        let merged = (self.keyed).merge(&stored, &new, &mut |total| scratch.hold(held + total))?;
        let Some(merged) = merged else {
            return Ok(None);
        };
        // The rows' bytes, about as large as the columns they come from.
        if !scratch.hold(held + 2 * merged.get_array_memory_size()) {
            return Ok(None);
        }
        keys.into_iter()
            .zip(expiries)
            .enumerate()
            .map(|(row, (key, old))| {
                let base_us = cursor.newest_us.get(&key).copied().unwrap_or(now_us);
                let keep = ttl.stamp(base_us, old, now_us);
                let mut value = Vec::from(ttl.start_value(keep, 0));
                encode_row(merged.columns(), row, &mut value).map_err(|e| {
                    internal(format!(
                        "a row of stream aggregate state has no encoding: {e}"
                    ))
                })?;
                Ok(ttl.write(key, Bytes::from(value), keep, old))
            })
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }

    /// The state rows of `entries` (keys and payloads), over `held` bytes the step already holds; `None` when `scratch`
    /// was refused.
    fn decode(
        &self,
        entries: &[(&Bytes, &[u8])],
        held: usize,
        scratch: &mut Scratch,
    ) -> Result<Option<RecordBatch>> {
        let schema = self.keyed.state_schema();
        let Some((first, _)) = entries.first() else {
            return Ok(Some(RecordBatch::new_empty(Arc::clone(schema))));
        };
        let bytes: usize = entries.iter().map(|(_, value)| value.len()).sum();
        if !scratch.hold(held + bytes) {
            return Ok(None);
        }
        let values: Vec<&[u8]> = entries.iter().map(|(_, value)| *value).collect();
        let columns = decode_rows(schema.fields(), &values).map_err(|e| {
            let group = key_group_of(first).map_or(0, KeyGroup::get);
            e.into_state_corrupt(self.spec.operator.0, &self.name(), group)
        })?;
        let options = RecordBatchOptions::new().with_row_count(Some(entries.len()));
        let rows = RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
            .map_err(|e| {
                corrupt(format!(
                    "stream aggregate rows do not fit their schema: {e}"
                ))
            })?;
        Ok(scratch
            .hold(held + rows.get_array_memory_size())
            .then_some(rows))
    }

    /// The results of `entries`; `None` when `scratch` was refused.
    fn results(
        &self,
        entries: &[(&Bytes, &[u8])],
        held: usize,
        scratch: &mut Scratch,
    ) -> Result<Option<Batch>> {
        let Some(states) = self.decode(entries, held, scratch)? else {
            return Ok(None);
        };
        let held = held + states.get_array_memory_size();
        let output = (self.keyed).finish(&states, &mut |total| scratch.hold(held + total))?;
        Ok(output.map(Batch::new))
    }

    /// Touches the group of an aggregate without grouping keys in an epoch that brought it no batch, as Spark's partial
    /// aggregate does with its one row of no input; returns the bytes that are missing when memory is short.
    async fn touch_global(&self, task: &mut Task) -> Result<Option<usize>> {
        if !self.spec.key_types.is_empty() || !task.owns_empty_key() {
            return Ok(None);
        }
        let key = (self.state_keys(&[], 1, &task.groups)?.pop())
            .ok_or_else(|| internal("the empty key has no state key"))?;
        if task.touched.contains(&key) {
            return Ok(None);
        }
        let found = if task.overlay.get(&key).is_none() {
            read(task.handle.as_mut(), BTreeSet::from([key])).await?
        } else {
            BTreeMap::new()
        };
        let input = Arc::clone(&self.spec.aggregate.input);
        let empty = Batch::new(RecordBatch::new_empty(input));
        task.cursor = Some(Cursor {
            num_rows: 0,
            start: 0,
            end: 0,
            bytes: 0,
            found,
            newest_us: BTreeMap::new(),
        });
        let folded = self.fold(&empty, task);
        let held = task.scratch.memory.size();
        task.scratch.release();
        task.cursor = None;
        Ok(match folded? {
            // The retry asks again for what was released here.
            OperatorOutput::NeedMemory { bytes } => Some(held + bytes),
            _ => None,
        })
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut Task) -> Result<EmitStep> {
        if task.emission.is_none() {
            if task.cursor.is_some() {
                return Err(internal(
                    "a barrier reached a stream aggregate inside a batch",
                ));
            }
            if task.epoch != Some(frame.epoch) {
                return Err(internal(format!(
                    "a barrier of epoch {} reached a stream aggregate in {:?}",
                    frame.epoch.0, task.epoch
                )));
            }
            if let Some(bytes) = self.touch_global(task).await? {
                return Ok(EmitStep::NeedMemory { bytes });
            }
            // Also at a watermark that did not move: groups of this epoch may have been closed as they came.
            task.emitted_us = task.evicted_us;
            if self.evicts().is_some() {
                task.evicted_us = task.evicted_us.max(task.watermark.for_eviction_us);
            }
            task.emission = Some(match self.spec.output {
                StreamAggregateOutput::Update => Emission::Update(None),
                StreamAggregateOutput::Append | StreamAggregateOutput::Complete => {
                    Emission::Scan(task.groups.start, None)
                }
            });
        }
        let step = match &task.emission {
            Some(Emission::Scan(group, from)) => {
                let (group, from) = (*group, from.clone());
                self.emit_scan(group, from, task).await
            }
            Some(Emission::Update(after)) => {
                let after = after.clone();
                self.emit_touched(after, task)
            }
            None => Ok(None),
        };
        let held = task.scratch.memory.size();
        task.scratch.release();
        match step? {
            // The retry asks again for what was released here.
            Some(EmitStep::NeedMemory { bytes }) => {
                return Ok(EmitStep::NeedMemory {
                    bytes: held + bytes,
                });
            }
            Some(step) => return Ok(step),
            None => {}
        }
        task.emission = None;
        task.touched.clear();
        task.forget_evicted(self.place)?;
        if frame.kind == BarrierKind::EpochOnly {
            task.settle_memory();
            return Ok(EmitStep::Done(None));
        }
        let overlay = &mut task.overlay;
        let sweep = (task.ttl).sweep(task.handle.as_mut(), overlay, &task.groups, task.now_us);
        task.expired_groups += sweep.await?;
        // After the sweep: a group that came back after it expired is stored again.
        task.delete_evicted(self.place)?;
        task.overlay.drain_into(task.handle.as_mut());
        let commit = task.released.commit(task.handle.as_mut(), frame.epoch);
        let snapshot = commit.await?;
        task.ttl.committed();
        task.settle_memory();
        Ok(EmitStep::Done(Some(vec![snapshot])))
    }

    /// The next touched groups after `after`; `None` when there are no more.
    fn emit_touched(&self, after: Option<Bytes>, task: &mut Task) -> Result<Option<EmitStep>> {
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut entries = Vec::new();
        let mut bytes = 0;
        for key in task.touched.range((from, Bound::Unbounded)) {
            let value = (task.overlay.get(key).flatten())
                .ok_or_else(|| internal("a touched group of a stream aggregate has no state"))?;
            bytes += value.len();
            entries.push((key, task.ttl.waiting(value)?.payload));
            if entries.len() == OUTPUT_ROWS || bytes >= STEP_BYTES {
                break;
            }
        }
        let Some(last) = entries.last().map(|(key, _)| Bytes::clone(key)) else {
            return Ok(None);
        };
        let Some(batch) = self.results(&entries, 0, &mut task.scratch)? else {
            return Ok(Some(EmitStep::NeedMemory {
                bytes: task.scratch.refused,
            }));
        };
        task.emission = Some(Emission::Update(Some(last)));
        Ok(Some(EmitStep::Batch(batch)))
    }

    /// The state keys of `group` a barrier emits, `from <= key < to`, and the first of them the state may hold and that
    /// was not emitted before.
    fn emitted_span(&self, group: KeyGroup, task: &Task) -> Result<(Bytes, Bytes, Bytes)> {
        if self.spec.output != StreamAggregateOutput::Append {
            let first = slot_start(group, self.place.slot);
            // A TTL that was turned off leaves its note behind the groups; a key that starts with a time has no TTL, and
            // may sort behind a note's.
            let to = match self.spec.time {
                None => entries_end(group, self.place.slot),
                Some(_) => slot_end(group, self.place.slot),
            };
            return Ok((first.clone(), to, first));
        }
        let (first, to) = if task.evicted_us == i64::MIN {
            // No watermark yet: nothing is closed.
            let first = slot_start(group, self.place.slot);
            (first.clone(), first)
        } else {
            self.place.expired(group, task.evicted_us)
        };
        let committed = if task.emitted_us == i64::MIN {
            first.clone()
        } else {
            self.place.expired(group, task.emitted_us).1
        };
        Ok((first, to, committed))
    }

    /// The next groups a barrier emits, from `from` in key group `group`; `None` when there are no more.
    async fn emit_scan(
        &self,
        mut group: u32,
        mut from: Option<Bytes>,
        task: &mut Task,
    ) -> Result<Option<EmitStep>> {
        let mut entries = Vec::new();
        let mut bytes = 0;
        while group < task.groups.end && entries.len() < OUTPUT_ROWS && bytes < STEP_BYTES {
            let (first, to, committed_from) = self.emitted_span(key_group(group)?, task)?;
            let start = from.take().unwrap_or(first);
            let span = Span {
                from: &start,
                to: &to,
                committed_from: &committed_from,
            };
            let chunk = (task.overlay)
                .read(task.handle.as_ref(), LAST_COMMIT, span, STEP_BYTES - bytes)
                .await?;
            bytes += chunk.read;
            entries.extend(chunk.entries);
            from = chunk.next;
            // A chunk is limited by bytes only: the rows over a batch are read again by the next step.
            if let Some((key, _)) = entries.get(OUTPUT_ROWS) {
                from = Some(key.clone());
                entries.truncate(OUTPUT_ROWS);
            }
            if from.is_none() {
                group += 1;
            }
        }
        if entries.is_empty() {
            if group >= task.groups.end {
                return Ok(None);
            }
            task.emission = Some(Emission::Scan(group, from));
            return Ok(Some(EmitStep::Continue));
        }
        let rows = (entries.iter())
            .map(|(key, value)| Ok((key, task.ttl.waiting(value)?.payload)))
            .collect::<Result<Vec<_>>>()?;
        let Some(batch) = self.results(&rows, bytes, &mut task.scratch)? else {
            return Ok(Some(EmitStep::NeedMemory {
                bytes: task.scratch.refused,
            }));
        };
        task.emission = Some(Emission::Scan(group, from));
        Ok(Some(EmitStep::Batch(batch)))
    }
}

impl StreamStateOp for StreamAggregate {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.keyed.output_schema())
    }

    /// Spark asks in append and update mode whenever the watermark moved, also when no group can leave
    /// (`StateStoreSaveExec.shouldRunAnotherBatch`).
    fn no_data_epoch(&self) -> NoDataEpoch {
        if self.evicts().is_some() {
            NoDataEpoch::OnWatermarkAdvance
        } else {
            BufferedTtl::no_data_epoch(self.ttl_clock())
        }
    }

    fn take_late(&self, local: &mut LocalState) -> Vec<LateRows> {
        task_of(local).map_or_else(|_| Vec::new(), |task| std::mem::take(&mut task.late))
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async move { Ok(Box::new(self.start(ctx).await?) as LocalState) })
    }

    fn prefetch<'a>(
        &'a self,
        _input: u32,
        batch: &'a Batch,
        budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async move { self.look_up(batch, budget, task_of(local)?).await })
    }

    fn process(
        &self,
        _input: u32,
        batch: &Batch,
        local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        let task = task_of(local)?;
        let output = self.fold(batch, task);
        let held = task.scratch.memory.size();
        task.scratch.release();
        Ok(match output? {
            // The retry asks again for what was released here.
            OperatorOutput::NeedMemory { bytes } => OperatorOutput::NeedMemory {
                bytes: held.saturating_add(bytes),
            },
            output => output,
        })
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
                    task.now_us = task.ttl.now_us(epoch);
                    task.watermark = epoch.watermark;
                }
                EmitTrigger::Barrier(frame) => return self.barrier(*frame, task).await,
                // The groups it closed leave at the barrier.
                EmitTrigger::Watermark(view) => task.watermark = *view,
                EmitTrigger::ProcessingTime { .. } => {}
            }
            Ok(EmitStep::Done(None))
        })
    }

    /// Groups must expire in a stream without new rows too.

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

/// The committed values of `keys`. A handle is not `Sync`, so the future may hold it only by `&mut`.
async fn read(
    handle: &mut dyn StateHandle,
    keys: BTreeSet<Bytes>,
) -> Result<BTreeMap<Bytes, Option<Bytes>>> {
    if keys.is_empty() {
        return Ok(BTreeMap::new());
    }
    let refs: Vec<KeyRef<'_>> = keys.iter().map(|key| KeyRef(key)).collect();
    let read = handle.multi_get(&refs, LAST_COMMIT);
    let values = read.await?;
    if values.len() != keys.len() {
        return Err(internal(format!(
            "a state read of {} keys returned {} values",
            keys.len(),
            values.len()
        )));
    }
    Ok(keys.into_iter().zip(values).collect())
}

fn task_of(local: &mut LocalState) -> Result<&mut Task> {
    local
        .downcast_mut::<Task>()
        .ok_or_else(|| internal("a stream aggregate was given another operator's state"))
}

fn key_group(group: u32) -> Result<KeyGroup> {
    KeyGroup::new(group).ok_or_else(|| internal(format!("{group} is not a key group")))
}

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

fn corrupt(message: impl Into<String>) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(message))
}

#[cfg(test)]
mod tests;
