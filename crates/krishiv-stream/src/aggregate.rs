// SPDX-License-Identifier: Apache-2.0
//! `StreamAggregate`: a grouped or global aggregate of a stream, in update and complete mode.
//!
//! One state row a group, the grouping keys as they first arrived and the aggregates' partial states, under the
//! `norm v1` bytes of the keys. A batch is aggregated on its own and its partial states are folded into the stored
//! ones, so a sum of floating point numbers adds in Spark's order: the stored sum, then the batch's own.
//!
//! A batch emits nothing. The barrier does: in update mode the groups the epoch touched, whether or not their result
//! changed, in complete mode every group. An aggregate without grouping keys has its one group, on the task that owns
//! the empty key's key group, before any row arrives (`count` 0, the other aggregates `NULL`).
//!
//! State grows with the number of groups: nothing is evicted here.
//!
//! # In two steps
//! Behind a [`partial::StreamPartialAggregate`] and an exchange by the grouping keys, the operator reads state rows
//! instead of input rows ([`StreamAggregateInput::States`]), any number of a group. Its state has the same layout, so a
//! restart may go from one form to the other, and the results are the same but for what depends on how the rows are
//! grouped on the way: whether a sum overflows before later rows bring it back, and the last bits of a sum of floating
//! point numbers. In two steps an epoch's rows of a task are one running sum, as in Spark; in one step each batch has
//! its own.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Bound, Range};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, InternalError, KrishivError, KrishivUnsupportedFeature,
};
use krishiv_exec::aggregate::AggregateSpec;
use krishiv_exec::aggregate::keyed_state::KeyedAggregate;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::rows::norm_key::{NormKeyEncoder, check_state_key_len};
use krishiv_exec::rows::row_value::{decode_rows, encode_row};
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_kernels::hash::routing::EMPTY_KEY_GROUP;
use krishiv_memory::Reservation;
use krishiv_state::key::{encode_key, key_group_of, slot_end, slot_start};
use krishiv_state::{KeyGroup, KeyRef, StateBackend, StateHandle, StateOperatorId};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::EpochId;

use crate::columns::key_column;
use crate::context::StreamTaskContext;
use crate::join::overlay::{Overlay, Span};
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, StatePlace, open_state};

pub mod incremental;
pub mod lower;
pub mod partial;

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

/// What a barrier emits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamAggregateOutput {
    /// The groups the epoch touched.
    Update,
    /// Every group.
    Complete,
}

/// What the rows that reach a [`StreamAggregate`] are.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StreamAggregateInput {
    /// The input of the aggregate.
    #[default]
    Rows,
    /// The state rows of [`partial::StreamPartialAggregate`]s: the grouping keys, then the partial states.
    States,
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
    /// What a barrier emits.
    pub output: StreamAggregateOutput,
    /// What the rows that reach the operator are.
    pub input: StreamAggregateInput,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The slots of the operator's states.
    pub layout: OperatorLayout,
    /// The snapshots of the checkpoint the query starts from; empty for a new query.
    pub restore: Option<RestoreFrom>,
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
    /// Holds the bytes of `cursor`.
    pinned: Reservation,
    /// The first row of the batch the next prefetch reads.
    resume: usize,
    /// The groups the epoch touched; their state rows are in `overlay`, which only a checkpoint empties.
    touched: BTreeSet<Bytes>,
    /// Whether the group of an aggregate without grouping keys is known to exist.
    seeded: bool,
    emission: Option<Emission>,
}

/// A prefetched batch.
struct Cursor {
    num_rows: usize,
    /// The rows of the batch this slice holds; the next slice starts at `end`.
    start: usize,
    end: usize,
    /// The bytes of `found`.
    bytes: usize,
    /// The committed state rows of the batch's groups that `overlay` does not hold.
    found: BTreeMap<Bytes, Option<Bytes>>,
}

/// How far a barrier has emitted.
enum Emission {
    /// The last touched group emitted.
    Update(Option<Bytes>),
    /// The key group being read, and the key to go on from inside it.
    Complete(u32, Option<Bytes>),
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
}

impl StreamAggregate {
    /// Checks `spec` and makes the operator.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the spec contradicts itself, or a grouping key's type has no state key.
    pub fn new(spec: StreamAggregateSpec) -> Result<Self> {
        if spec.key_types.len() != spec.aggregate.group_by.len() {
            return Err(internal(format!(
                "a stream aggregate has {} grouping keys and {} key types",
                spec.aggregate.group_by.len(),
                spec.key_types.len()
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
        let place = spec.layout.place(&encoder.state_name(STATE_NAME))?;
        Ok(Self {
            spec,
            keyed,
            encoder,
            place,
        })
    }

    /// The name of the state of an aggregate grouped by keys of `key_types`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a key's type has no state key.
    pub fn state_name(key_types: &[DataType]) -> Result<String> {
        Ok(NormKeyEncoder::new(key_types)?.state_name(STATE_NAME))
    }

    fn name(&self) -> String {
        self.encoder.state_name(STATE_NAME)
    }

    /// The schema of the rows that reach the operator.
    fn input_schema(&self) -> &SchemaRef {
        match self.spec.input {
            StreamAggregateInput::Rows => &self.spec.aggregate.input,
            StreamAggregateInput::States => self.keyed.state_schema(),
        }
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<Task> {
        let spec = &self.spec;
        let backend = spec.backend.as_ref();
        let handle = open_state(
            backend,
            ctx,
            spec.operator,
            &spec.layout,
            spec.restore.as_ref(),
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
            touched: BTreeSet::new(),
            seeded: false,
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
        norm.iter()
            .zip(key_groups)
            .map(|(norm, group)| {
                let group = u32::from(group);
                if !groups.contains(&group) {
                    return Err(internal(format!(
                        "a row of key group {group} reached the wrong stream aggregate task"
                    )));
                }
                let key = encode_key(key_group(group)?, self.place.slot, norm);
                check_state_key_len(key.len(), self.spec.operator.0, &name)?;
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
        let input = self.input_schema();
        if data.num_columns() != input.fields().len() {
            return Err(internal(format!(
                "a stream aggregate of {} columns was given {}",
                input.fields().len(),
                data.num_columns()
            )));
        }
        let num_rows = batch.num_rows();
        let keys = if self.spec.key_types.is_empty() {
            if num_rows == 0 && !task.owns_empty_key() {
                Vec::new()
            } else {
                self.state_keys(&[], 1, &task.groups)?
            }
        } else {
            let columns = (self.spec.aggregate.group_by.iter().enumerate())
                .map(|(key, &column)| {
                    let ordinal = match self.spec.input {
                        StreamAggregateInput::Rows => column,
                        StreamAggregateInput::States => key,
                    };
                    key_column(data, ordinal, None)
                })
                .collect::<Result<Vec<_>>>()?;
            self.state_keys(&columns, num_rows, &task.groups)?
        };
        // Without grouping keys one state key stands for every row.
        let chunk = if self.spec.key_types.is_empty() {
            1
        } else {
            PREFETCH_ROWS
        };
        let start = task.resume;
        let mut end = start;
        let mut found = BTreeMap::new();
        let mut bytes = 0;
        for rows in keys.get(start..).unwrap_or_default().chunks(chunk) {
            end += rows.len();
            let wanted: BTreeSet<Bytes> = (rows.iter())
                .filter(|key| task.overlay.get(key).is_none() && !found.contains_key(*key))
                .cloned()
                .collect();
            for (key, value) in read(task.handle.as_mut(), wanted).await? {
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
        task.pinned.shrink(task.pinned.size());
        let _refused = task.pinned.try_grow(bytes);
        task.cursor = Some(Cursor {
            num_rows,
            start,
            end,
            bytes,
            found,
        });
        Ok(if end < num_rows {
            PrefetchStep::More
        } else {
            PrefetchStep::Ready
        })
    }

    /// Folds the prefetched `batch` into the state rows of its groups.
    fn fold(&self, batch: &Batch, task: &mut Task) -> Result<OperatorOutput> {
        let cursor = (task.cursor.as_ref())
            .filter(|cursor| cursor.num_rows == batch.num_rows())
            .ok_or_else(|| internal("a batch of a stream aggregate was not prefetched"))?;
        if self.spec.key_types.is_empty() && !task.groups.contains(&EMPTY_KEY_GROUP) {
            // An empty batch: `look_up` refused any other.
            task.cursor = None;
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        let missing = cursor.bytes.saturating_sub(task.pinned.size());
        if task.pinned.try_grow(missing).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes: missing });
        }
        let end = cursor.end;
        let slice;
        let part = if cursor.start == 0 && end == batch.num_rows() {
            batch
        } else {
            let length = end.saturating_sub(cursor.start);
            slice = Batch::new(batch.data().slice(cursor.start, length));
            &slice
        };
        let folded = self.fold_rows(part, cursor, &task.overlay, &task.groups, &mut task.scratch);
        let Some(rows) = folded? else {
            return Ok(OperatorOutput::NeedMemory {
                bytes: task.scratch.refused,
            });
        };
        let bytes = rows
            .iter()
            .map(|(key, value)| Overlay::entry_bytes(key, value) + TOUCHED_BYTES)
            .sum();
        if task.memory.try_grow(bytes).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        task.cursor = None;
        task.pinned.shrink(task.pinned.size());
        task.resume = if end < batch.num_rows() { end } else { 0 };
        for (key, value) in rows {
            task.touched.insert(key.clone());
            task.overlay.put(key, value);
        }
        task.settle_memory();
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    /// The new state rows of the groups of `batch`; `None` when `scratch` was refused.
    fn fold_rows(
        &self,
        batch: &Batch,
        cursor: &Cursor,
        overlay: &Overlay,
        groups: &Range<u32>,
        scratch: &mut Scratch,
    ) -> Result<Option<Vec<(Bytes, Bytes)>>> {
        let reserve = &mut |total| scratch.hold(total);
        let new = match self.spec.input {
            StreamAggregateInput::Rows => self.keyed.partial(batch, reserve),
            StreamAggregateInput::States => self.keyed.combine(batch.data(), reserve),
        }?;
        let Some(new) = new else {
            return Ok(None);
        };
        if new.num_rows() == 0 {
            return Ok(Some(Vec::new()));
        }
        let columns = &new.columns()[..self.keyed.keys()];
        let keys = self.state_keys(columns, new.num_rows(), groups)?;
        let mut stored = Vec::new();
        for key in &keys {
            let value = match overlay.get(key) {
                Some(value) => value,
                None => (cursor.found.get(key))
                    .ok_or_else(|| internal("a group of a stream aggregate was not looked up"))?
                    .as_ref(),
            };
            stored.extend(value.map(|value| (key, value)));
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
            .enumerate()
            .map(|(row, key)| {
                let mut value = Vec::from(self.place.start_value(0));
                encode_row(merged.columns(), row, &mut value).map_err(|e| {
                    internal(format!(
                        "a row of stream aggregate state has no encoding: {e}"
                    ))
                })?;
                Ok((key, Bytes::from(value)))
            })
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }

    /// The state rows of `entries`, over `held` bytes the step already holds; `None` when `scratch` was refused.
    fn decode(
        &self,
        entries: &[(&Bytes, &Bytes)],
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
        let values = entries
            .iter()
            .map(|(_, value)| self.place.read_value(value))
            .collect::<Result<Vec<_>>>()?;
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
        entries: &[(&Bytes, &Bytes)],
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

    /// Makes the group of an aggregate without grouping keys when no state row of it exists; returns the bytes that are
    /// missing when memory is short.
    async fn seed(&self, task: &mut Task) -> Result<Option<usize>> {
        if task.seeded || !self.spec.key_types.is_empty() || !task.owns_empty_key() {
            return Ok(None);
        }
        let key = (self.state_keys(&[], 1, &task.groups)?.pop())
            .ok_or_else(|| internal("the empty key has no state key"))?;
        if task.overlay.get(&key).is_none() {
            let found = read(task.handle.as_mut(), BTreeSet::from([key])).await?;
            if found.values().all(Option::is_none) {
                let input = Arc::clone(self.input_schema());
                let empty = Batch::new(RecordBatch::new_empty(input));
                task.cursor = Some(Cursor {
                    num_rows: 0,
                    start: 0,
                    end: 0,
                    bytes: 0,
                    found,
                });
                let folded = self.fold(&empty, task);
                let held = task.scratch.memory.size();
                task.scratch.release();
                task.cursor = None;
                if let OperatorOutput::NeedMemory { bytes } = folded? {
                    // The retry asks again for what was released here.
                    return Ok(Some(held + bytes));
                }
            }
        }
        task.seeded = true;
        Ok(None)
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
            if let Some(bytes) = self.seed(task).await? {
                return Ok(EmitStep::NeedMemory { bytes });
            }
            task.emission = Some(match self.spec.output {
                StreamAggregateOutput::Update => Emission::Update(None),
                StreamAggregateOutput::Complete => Emission::Complete(task.groups.start, None),
            });
        }
        let step = match &task.emission {
            Some(Emission::Complete(group, from)) => {
                let (group, from) = (*group, from.clone());
                self.emit_all(group, from, task).await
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
        if frame.kind == BarrierKind::EpochOnly {
            task.settle_memory();
            return Ok(EmitStep::Done(None));
        }
        task.overlay.drain_into(task.handle.as_mut());
        let commit = task.released.commit(task.handle.as_mut(), frame.epoch);
        let snapshot = commit.await?;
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
            entries.push((key, value));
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

    /// The next groups of the whole state, from `from` in key group `group`; `None` when there are no more.
    async fn emit_all(
        &self,
        mut group: u32,
        mut from: Option<Bytes>,
        task: &mut Task,
    ) -> Result<Option<EmitStep>> {
        let mut entries = Vec::new();
        let mut bytes = 0;
        while group < task.groups.end && entries.len() < OUTPUT_ROWS && bytes < STEP_BYTES {
            let first = slot_start(key_group(group)?, self.place.slot);
            let to = slot_end(key_group(group)?, self.place.slot);
            let start = from.take().unwrap_or(first);
            let span = Span {
                from: &start,
                to: &to,
                committed_from: &start,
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
            task.emission = Some(Emission::Complete(group, from));
            return Ok(Some(EmitStep::Continue));
        }
        let rows: Vec<_> = entries.iter().map(|(key, value)| (key, value)).collect();
        let Some(batch) = self.results(&rows, bytes, &mut task.scratch)? else {
            return Ok(Some(EmitStep::NeedMemory {
                bytes: task.scratch.refused,
            }));
        };
        task.emission = Some(Emission::Complete(group, from));
        Ok(Some(EmitStep::Batch(batch)))
    }
}

impl StreamStateOp for StreamAggregate {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.keyed.output_schema())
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
                EmitTrigger::EpochStart(epoch) => task.epoch = Some(epoch.epoch),
                EmitTrigger::Barrier(frame) => return self.barrier(*frame, task).await,
                // Without a window no group leaves at a watermark.
                EmitTrigger::Watermark(_) | EmitTrigger::ProcessingTime { .. } => {}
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
