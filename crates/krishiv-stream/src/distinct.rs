// SPDX-License-Identifier: Apache-2.0
//! `SELECT DISTINCT`, `UNION` and a one-set distinct aggregate's arguments over a change stream (0.4 M1 design §3):
//! a row is emitted with weight `+1` when its first copy arrives and `-1` when its last copy is retracted.
//!
//! The row is the whole input row, or a distinct aggregate's `(group key, arguments)`. The latter is routed by the
//! group key alone, so its state is in the key group of the aggregate that reads it.
//!
//! The state is that of [`DistinctRows`], per key group: `distinct` (`norm(row)` ‖ `RowValue(row)` → weight) and
//! `distinct_rep` (`norm(row)` → the emitted row).
//!
//! The input Δ of an epoch is held until the barrier and evaluated as one, so a retraction that arrives before its
//! insertion in the same epoch is not late. The held batches are charged to the task's reservation and do not
//! spill. Only the keys the Δ touches are read, and what evaluating them builds is charged before it is built.
//! Writes stay in the [`Overlay`] until a checkpoint barrier commits them.
//!
//! [`lower`] makes the operator's [`StreamDistinctSpec`] from its plan node.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::ivm::distinct::DistinctRows;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::rows::norm_key::NormKeyEncoder;
use krishiv_exec::rows::row_value::decode_rows;
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_memory::Reservation;
use krishiv_state::key::encode_key;
use krishiv_state::{
    KeyGroup, KeyRef, SCHEMA_ID_BYTES, StateBackend, StateHandle, StateOperatorId,
};
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::EpochId;

use crate::context::StreamTaskContext;
use crate::ivm_state::{
    Evaluated, LAST_COMMIT, LOAD_SLICE_BYTES, Table, concat, corrupt, internal, own_group, refused,
    value_of, weight_value,
};
use crate::join::overlay::Overlay;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, StatePlace, open_state};

pub mod lower;
#[cfg(test)]
mod tests;

/// The rows encoded between two charges to the pool.
const SCRATCH_ROWS: usize = 1024;

/// What a row's vectors and map entries take besides its encoded bytes.
const ROW_SCRATCH_BYTES: usize = 64;

/// A distinct over a change stream: its input and its state.
#[derive(Debug, Clone)]
pub struct StreamDistinctSpec {
    /// The operator's id in the query.
    pub operator: StateOperatorId,
    /// The input's schema.
    pub schema: SchemaRef,
    /// The input columns a row is made of, which are the output's: the group key, then the distinct arguments.
    pub columns: Vec<usize>,
    /// How many of `columns`, from the first, are the group key that routes a row: all of them for
    /// `SELECT DISTINCT`, none for a global aggregate.
    pub group_columns: usize,
    /// `krishiv.ivm.lateRetraction`.
    pub late: LateRetraction,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The slots of the operator's states.
    pub layout: OperatorLayout,
    /// The snapshots to start from; empty for a new query.
    pub restore: Option<RestoreFrom>,
}

/// The streaming distinct operator.
#[derive(Debug)]
pub struct StreamDistinct {
    spec: StreamDistinctSpec,
    /// The output's schema: `spec.columns` of the input.
    output: SchemaRef,
    types: Vec<DataType>,
    /// Routes a row by its group key.
    router: NormKeyEncoder,
    rows: StatePlace,
    reps: StatePlace,
}

/// One task's state.
struct DistinctTask {
    handle: Box<dyn StateHandle>,
    released: ReleasedThrough,
    groups: Range<u32>,
    memory: Reservation,
    epoch: Option<EpochId>,
    rows: Table,
    reps: Table,
    /// The epoch's input Δ.
    pending: Vec<Batch>,
    pending_bytes: usize,
    /// The retracted weight `warn_drop` dropped.
    late_dropped: u64,
}

fn task_of(local: &mut LocalState) -> Result<&mut DistinctTask> {
    local
        .downcast_mut::<DistinctTask>()
        .ok_or_else(|| internal("a stream distinct was given another operator's state"))
}

impl DistinctTask {
    /// Loads the stored entries and representatives of `keys`, the waiting writes over the committed ones; returns
    /// the bytes that are missing when the pool refuses them.
    async fn load(
        &mut self,
        keys: &BTreeMap<Vec<u8>, KeyGroup>,
        state: &mut DistinctRows,
    ) -> Result<Option<usize>> {
        // Per key with a stored row, its longest `RowValue`. The representative is one of those rows.
        let mut longest: BTreeMap<&[u8], usize> = BTreeMap::new();
        let handle = self.handle.as_ref();
        for (norm_key, &group) in keys {
            // A key holds any number of byte-distinct variants.
            let missing = self
                .rows
                .load_entries(
                    handle,
                    norm_key,
                    group,
                    &mut self.memory,
                    |state_key, weight| {
                        let row = state_key.len().saturating_sub(norm_key.len());
                        let most = longest.entry(norm_key.as_slice()).or_default();
                        *most = (*most).max(row);
                        state.load_row(state_key, weight);
                    },
                )
                .await?;
            if missing.is_some() {
                return Ok(missing);
            }
        }
        // Representatives are read in slices, each charged before it is read: the read value and its copy in
        // `state` are each no longer than the key's longest row and the bytes before it.
        let mut wanted = Vec::new();
        let mut bytes = 0;
        for (norm_key, &group) in keys {
            let Some(&row) = longest.get(norm_key.as_slice()) else {
                // A key without a row has no representative.
                continue;
            };
            let key = encode_key(group, self.reps.place.slot, norm_key);
            let size = 2 * (row + 1 + SCHEMA_ID_BYTES) + norm_key.len() + key.len();
            if bytes + size > LOAD_SLICE_BYTES && !wanted.is_empty() {
                if let Some(missing) = self.load_reps(&wanted, bytes, state).await? {
                    return Ok(Some(missing));
                }
                wanted.clear();
                bytes = 0;
            }
            bytes += size;
            wanted.push((norm_key.as_slice(), key));
        }
        self.load_reps(&wanted, bytes, state).await
    }

    /// Loads the representatives of `wanted` (state name keys, sorted) after charging `bytes` for them; returns
    /// `bytes` when the pool refuses.
    async fn load_reps(
        &mut self,
        wanted: &[(&[u8], Bytes)],
        bytes: usize,
        state: &mut DistinctRows,
    ) -> Result<Option<usize>> {
        if self.memory.try_grow(bytes).is_err() {
            return Ok(Some(bytes));
        }
        let mut stored = Vec::with_capacity(wanted.len());
        for (norm_key, key) in wanted {
            match self.reps.overlay.get(key) {
                Some(Some(value)) => load_rep(self.reps.place, state, norm_key, value)?,
                Some(None) => {}
                None => stored.push((*norm_key, key)),
            }
        }
        if stored.is_empty() {
            return Ok(None);
        }
        let refs: Vec<KeyRef<'_>> = stored.iter().map(|(_, key)| KeyRef(key)).collect();
        let found = self.handle.multi_get(&refs, LAST_COMMIT).await?;
        if found.len() != stored.len() {
            return Err(internal(format!(
                "{} state values for {} keys",
                found.len(),
                stored.len()
            )));
        }
        for ((norm_key, _), value) in stored.iter().zip(&found) {
            if let Some(value) = value {
                load_rep(self.reps.place, state, norm_key, value)?;
            }
        }
        Ok(None)
    }

    /// The bytes of the held batches and of the writes since the last checkpoint.
    fn held_bytes(&self) -> usize {
        self.pending_bytes + self.rows.overlay.held_bytes() + self.reps.overlay.held_bytes()
    }

    fn refused(&mut self, missing: usize) -> Evaluated {
        let held = self.held_bytes();
        refused(&mut self.memory, held, missing)
    }

    fn settle_memory(&mut self) {
        let held = self.held_bytes();
        self.memory.shrink(self.memory.size().saturating_sub(held));
    }
}

fn load_rep(
    place: StatePlace,
    state: &mut DistinctRows,
    norm_key: &[u8],
    value: &[u8],
) -> Result<()> {
    state.load_rep(norm_key.to_vec(), place.read_value(value)?.to_vec());
    Ok(())
}

impl StreamDistinct {
    /// The operator of `spec`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no column, a column the input does not have, more group columns than columns, or a type
    /// that is never a key.
    pub fn new(spec: StreamDistinctSpec) -> Result<Self> {
        let output = spec
            .schema
            .project(&spec.columns)
            .map_err(|e| internal(format!("a stream distinct's columns: {e}")))?;
        let types = output
            .fields()
            .iter()
            .map(|field| DataType::from_arrow_field(field))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        // Fails here, not in the first epoch, for types that cannot be keys.
        let [rows, reps] = Self::state_names(spec.operator, &types)?;
        let (rows, reps) = (spec.layout.place(&rows)?, spec.layout.place(&reps)?);
        let group_types = types.get(..spec.group_columns).ok_or_else(|| {
            internal(format!(
                "a stream distinct routes by {} of its {} columns",
                spec.group_columns,
                types.len()
            ))
        })?;
        let router = NormKeyEncoder::new(group_types)?;
        Ok(Self {
            spec,
            output: Arc::new(output),
            types,
            router,
            rows,
            reps,
        })
    }

    /// The names of the states of a distinct over columns of `types`: the rows, then the representatives.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a column's type has no state key.
    pub fn state_names(operator: StateOperatorId, types: &[DataType]) -> Result<[String; 2]> {
        let names = DistinctRows::new(operator.0, types)?;
        Ok([names.distinct_state_name(), names.rep_state_name()].map(str::to_owned))
    }

    /// The retracted weight `warn_drop` dropped in the task that owns `local`.
    ///
    /// # Errors
    /// An internal error when `local` is another operator's.
    pub fn late_dropped(&self, local: &mut LocalState) -> Result<u64> {
        Ok(task_of(local)?.late_dropped)
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<DistinctTask> {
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
        Ok(DistinctTask {
            handle,
            released: ctx.released.clone(),
            groups: ctx.key_groups.clone(),
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            rows: Table::new(self.rows),
            reps: Table::new(self.reps),
            pending: Vec::new(),
            pending_bytes: 0,
            late_dropped: 0,
        })
    }

    fn hold(&self, batch: &Batch, task: &mut DistinctTask) -> Result<OperatorOutput> {
        if task.epoch.is_none() {
            return Err(internal(
                "a stream distinct got a batch before an epoch began",
            ));
        }
        let columns = self.spec.schema.fields().len();
        if batch.data().num_columns() != columns {
            return Err(internal(format!(
                "a stream distinct of {columns} columns got {}",
                batch.data().num_columns()
            )));
        }
        let batch = batch.project(&self.spec.columns)?;
        let bytes = batch.data().get_array_memory_size() + batch.data().num_rows() * 8;
        if task.memory.try_grow(bytes).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        task.pending_bytes += bytes;
        task.pending.push(batch);
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    /// Integrates the epoch's Δ into the overlay and returns the rows that appeared or disappeared.
    async fn evaluate(&self, task: &mut DistinctTask) -> Result<Evaluated> {
        // The joined columns are about as large as the batches they join.
        let joined = task.pending_bytes;
        if task.memory.try_grow(joined).is_err() {
            return Ok(task.refused(joined));
        }
        let (columns, weights) = concat(&task.pending, self.types.len())?;
        let mut state = DistinctRows::new(self.spec.operator.0, &self.types)?;
        let num_rows = weights.len();
        // The norm keys are charged a slice at a time, their length being known only once encoded.
        let mut norm = Vec::with_capacity(num_rows.min(SCRATCH_ROWS));
        let mut groups = Vec::with_capacity(num_rows.min(SCRATCH_ROWS));
        let mut encoded = 0;
        for from in (0..num_rows).step_by(SCRATCH_ROWS) {
            let rows = SCRATCH_ROWS.min(num_rows - from);
            let slice: Vec<ArrayRef> = columns.iter().map(|c| c.slice(from, rows)).collect();
            let keys = state.encoder().encode(&slice, rows)?;
            let bytes: usize = keys.iter().map(Vec::len).sum();
            let charge = bytes + rows * ROW_SCRATCH_BYTES;
            if task.memory.try_grow(charge).is_err() {
                return Ok(task.refused(charge));
            }
            encoded += bytes;
            groups.extend(
                self.router
                    .key_groups(&slice[..self.spec.group_columns], rows)?,
            );
            norm.extend(keys);
        }
        // The Δ by key and row, the state's new rows and the writes to make are each about as large as the
        // encoded rows; all are charged before they are built.
        let scratch = 4 * encoded + joined + num_rows * ROW_SCRATCH_BYTES;
        if task.memory.try_grow(scratch).is_err() {
            return Ok(task.refused(scratch));
        }
        let mut keys = BTreeMap::new();
        for (norm_key, group) in norm.into_iter().zip(groups) {
            keys.insert(norm_key, own_group(group, &task.groups)?);
        }
        if let Some(bytes) = task.load(&keys, &mut state).await? {
            return Ok(task.refused(bytes));
        }
        let before: Vec<Option<Vec<u8>>> = keys
            .keys()
            .map(|norm_key| state.rep(norm_key).map(<[u8]>::to_vec))
            .collect();
        let delta = state.prepare(&columns, &weights, self.spec.late)?;
        let output = state.apply(&delta)?;

        // What changed: the weight of every row of the Δ and the representative of every key.
        let mut rows = Vec::new();
        for (norm_key, row, _) in delta.rows() {
            let group = keys
                .get(norm_key)
                .ok_or_else(|| internal("a distinct Δ row of a key that was not loaded"))?;
            let state_key = [norm_key, row].concat();
            let key = encode_key(*group, task.rows.place.slot, &state_key);
            rows.push((key, state.weight(&state_key)));
        }
        let reps: Vec<(Bytes, Option<Bytes>)> = keys
            .iter()
            .zip(&before)
            .filter(|((norm_key, _), before)| state.rep(norm_key) != before.as_deref())
            .map(|((norm_key, &group), _)| {
                let value = state
                    .rep(norm_key)
                    .map(|rep| value_of(task.reps.place, rep));
                (encode_key(group, task.reps.place.slot, norm_key), value)
            })
            .collect();

        let bytes: usize = rows
            .iter()
            .map(|(key, weight)| Overlay::entry_bytes(key, &weight_value(task.rows.place, *weight)))
            .chain(reps.iter().map(|(key, value)| {
                Overlay::entry_bytes(key, value.as_ref().unwrap_or(&Bytes::new()))
            }))
            // The output is decoded from its rows, after the state is written.
            .chain(output.iter().map(|row| 2 * row.row.len() + 8))
            .sum();
        if task.memory.try_grow(bytes).is_err() {
            return Ok(task.refused(bytes));
        }
        for (key, weight) in rows {
            task.rows.set_weight(key, weight);
        }
        for (key, value) in reps {
            match value {
                Some(value) => task.reps.overlay.put(key, value),
                None => task.reps.overlay.delete(key),
            }
        }
        task.late_dropped += delta.late_retractions_dropped();
        task.pending.clear();
        task.pending_bytes = 0;
        if output.is_empty() {
            task.settle_memory();
            return Ok(Evaluated::Done(None));
        }
        let values: Vec<&[u8]> = output.iter().map(|row| row.row.as_slice()).collect();
        let columns = decode_rows(self.output.fields(), &values)
            .map_err(|e| corrupt(format!("a distinct row could not be decoded: {e}")))?;
        let data = RecordBatch::try_new(Arc::clone(&self.output), columns)
            .map_err(|e| internal(format!("a stream distinct could not build its output: {e}")))?;
        let weights = Int64Array::from_iter_values(output.iter().map(|row| row.weight));
        let batch = Batch::with_weights(data, Weights::Column(weights))?;
        // The batch leaves the task here; its bytes are the next operator's.
        task.settle_memory();
        Ok(Evaluated::Done(Some(batch)))
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut DistinctTask) -> Result<EmitStep> {
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream distinct in {:?}",
                frame.epoch.0, task.epoch
            )));
        }
        if !task.pending.is_empty() {
            match self.evaluate(task).await? {
                Evaluated::NeedMemory(bytes) => return Ok(EmitStep::NeedMemory { bytes }),
                Evaluated::Done(Some(output)) => return Ok(EmitStep::Batch(output)),
                Evaluated::Done(None) => {}
            }
        }
        if frame.kind == BarrierKind::EpochOnly {
            return Ok(EmitStep::Done(None));
        }
        let handle = task.handle.as_mut();
        task.rows.stage(handle).await?;
        task.reps.stage(handle).await?;
        let snapshot = task.released.commit(handle, frame.epoch).await?;
        task.settle_memory();
        Ok(EmitStep::Done(Some(vec![snapshot])))
    }
}

impl StreamStateOp for StreamDistinct {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async move { Ok(Box::new(self.start(ctx).await?) as LocalState) })
    }

    fn prefetch<'a>(
        &'a self,
        _input: u32,
        _batch: &'a Batch,
        _budget: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async { Ok(PrefetchStep::Ready) })
    }

    fn process(
        &self,
        _input: u32,
        batch: &Batch,
        local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        self.hold(batch, task_of(local)?)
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
                EmitTrigger::Watermark(_) | EmitTrigger::ProcessingTime { .. } => {}
            }
            Ok(EmitStep::Done(None))
        })
    }

    /// Nothing: the held Δ and the writes since the last checkpoint must stay readable.
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}
