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
//! spill. Only the keys the Δ touches are read. Writes stay in the [`Overlay`] until a checkpoint barrier commits
//! them.
//!
//! [`lower`] makes the operator's [`StreamDistinctSpec`] from its plan node.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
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
    KeyGroup, KeyRef, StateBackend, StateNamespace, StateOperatorId, StateSnapshot,
};
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, QueryId};

use crate::context::StreamTaskContext;
use crate::ivm_state::{
    LAST_COMMIT, NO_TTL, Table, concat, corrupt, internal, own_group, weight_value,
};
use crate::join::overlay::Overlay;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};

pub mod lower;
#[cfg(test)]
mod tests;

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
    /// The snapshots to start from; empty for a new query.
    pub restore: Vec<StateSnapshot>,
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
}

/// One task's state.
struct DistinctTask {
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
    /// Loads the stored entries and representatives of `keys`, the waiting writes over the committed ones.
    async fn load(
        &mut self,
        keys: &BTreeMap<Vec<u8>, KeyGroup>,
        state: &mut DistinctRows,
    ) -> Result<()> {
        for (norm_key, &group) in keys {
            for (state_key, weight) in self.rows.entries(norm_key, group).await? {
                state.load_row(state_key, weight);
            }
        }
        let mut wanted = Vec::new();
        for (norm_key, &group) in keys {
            let key = encode_key(group, norm_key);
            match self.reps.overlay.get(&key) {
                Some(Some(value)) => load_rep(state, norm_key, value)?,
                Some(None) => {}
                None => wanted.push((norm_key, key)),
            }
        }
        if wanted.is_empty() {
            return Ok(());
        }
        let refs: Vec<KeyRef<'_>> = wanted.iter().map(|(_, key)| KeyRef(key)).collect();
        let found = self.reps.handle.multi_get(&refs, LAST_COMMIT).await?;
        if found.len() != wanted.len() {
            return Err(internal(format!(
                "{} state values for {} keys",
                found.len(),
                wanted.len()
            )));
        }
        for ((norm_key, _), value) in wanted.iter().zip(&found) {
            if let Some(value) = value {
                load_rep(state, norm_key, value)?;
            }
        }
        Ok(())
    }

    fn settle_memory(&mut self) {
        let held =
            self.pending_bytes + self.rows.overlay.held_bytes() + self.reps.overlay.held_bytes();
        self.memory.shrink(self.memory.size().saturating_sub(held));
    }
}

fn load_rep(state: &mut DistinctRows, norm_key: &[u8], value: &[u8]) -> Result<()> {
    match value.split_first() {
        Some((&NO_TTL, rep)) => {
            state.load_rep(norm_key.to_vec(), rep.to_vec());
            Ok(())
        }
        _ => Err(corrupt("a distinct representative without its flag byte")),
    }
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
        DistinctRows::new(spec.operator.0, &types)?;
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
        })
    }

    /// The retracted weight `warn_drop` dropped in the task that owns `local`.
    ///
    /// # Errors
    /// An internal error when `local` is another operator's.
    pub fn late_dropped(&self, local: &mut LocalState) -> Result<u64> {
        Ok(task_of(local)?.late_dropped)
    }

    async fn open(&self, query: QueryId, name: &str, groups: &Range<u32>) -> Result<Table> {
        let namespace = StateNamespace {
            query,
            operator: self.spec.operator,
            name: name.to_owned().into(),
        };
        let backend = self.spec.backend.as_ref();
        Table::open(backend, &self.spec.restore, namespace, groups).await
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<DistinctTask> {
        let names = DistinctRows::new(self.spec.operator.0, &self.types)?;
        let rows = self
            .open(ctx.query, names.distinct_state_name(), &ctx.key_groups)
            .await?;
        let reps = self
            .open(ctx.query, names.rep_state_name(), &ctx.key_groups)
            .await?;
        Ok(DistinctTask {
            groups: ctx.key_groups.clone(),
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            rows,
            reps,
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
    async fn evaluate(&self, task: &mut DistinctTask) -> Result<Option<Batch>> {
        let (columns, weights) = concat(&task.pending, self.types.len())?;
        let mut state = DistinctRows::new(self.spec.operator.0, &self.types)?;
        let num_rows = weights.len();
        let norm = state.encoder().encode(&columns, num_rows)?;
        let groups = self
            .router
            .key_groups(&columns[..self.spec.group_columns], num_rows)?;
        let mut keys = BTreeMap::new();
        for (norm_key, group) in norm.into_iter().zip(groups) {
            keys.insert(norm_key, own_group(group, &task.groups)?);
        }
        task.load(&keys, &mut state).await?;
        let delta = state.prepare(&columns, &weights, self.spec.late)?;
        let output = state.apply(&delta)?;

        // What changed: the weight of every row of the Δ and the representative of every key.
        let mut rows = Vec::new();
        for (norm_key, row, _) in delta.rows() {
            let group = keys
                .get(norm_key)
                .ok_or_else(|| internal("a distinct Δ row of a key that was not loaded"))?;
            let state_key = [norm_key, row].concat();
            rows.push((encode_key(*group, &state_key), state.weight(&state_key)));
        }
        let reps: Vec<(Bytes, Option<Bytes>)> = keys
            .iter()
            .map(|(norm_key, &group)| {
                let value = state
                    .rep(norm_key)
                    .map(|rep| [&[NO_TTL][..], rep].concat().into());
                (encode_key(group, norm_key), value)
            })
            .collect();

        let bytes: usize = rows
            .iter()
            .map(|(key, weight)| Overlay::entry_bytes(key, &weight_value(*weight)))
            .chain(reps.iter().map(|(key, value)| {
                Overlay::entry_bytes(key, value.as_ref().unwrap_or(&Bytes::new()))
            }))
            .sum();
        // The barrier cannot ask the driver to wait, so this is a hard failure of the epoch.
        task.memory.try_grow(bytes)?;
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
        task.settle_memory();

        if output.is_empty() {
            return Ok(None);
        }
        let values: Vec<&[u8]> = output.iter().map(|row| row.row.as_slice()).collect();
        let columns = decode_rows(self.output.fields(), &values)
            .map_err(|e| corrupt(format!("a distinct row could not be decoded: {e}")))?;
        let data = RecordBatch::try_new(Arc::clone(&self.output), columns)
            .map_err(|e| internal(format!("a stream distinct could not build its output: {e}")))?;
        let weights = Int64Array::from_iter_values(output.iter().map(|row| row.weight));
        Ok(Some(Batch::with_weights(data, Weights::Column(weights))?))
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut DistinctTask) -> Result<EmitStep> {
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream distinct in {:?}",
                frame.epoch.0, task.epoch
            )));
        }
        if !task.pending.is_empty()
            && let Some(output) = self.evaluate(task).await?
        {
            return Ok(EmitStep::Batch(output));
        }
        if frame.kind == BarrierKind::EpochOnly {
            return Ok(EmitStep::Done(None));
        }
        let mut snapshots = Vec::with_capacity(2);
        for table in [&mut task.rows, &mut task.reps] {
            snapshots.push(table.commit(frame.epoch).await?);
        }
        task.settle_memory();
        Ok(EmitStep::Done(Some(snapshots)))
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
