// SPDX-License-Identifier: Apache-2.0
//! `GROUP BY` over a change stream whose aggregates cannot be inverted (0.4 M1 design §4): the groups an epoch
//! touches are evaluated again from their stored rows. A changed group emits its old row with weight `-1` and its new
//! one with `+1`; an unchanged one emits nothing.
//!
//! The state is that of [`RecomputeGroups`], per key group: `groups` (`norm(g)` ‖ `RowValue(g, args)` → weight) and
//! `out` (`norm(g)` → the last emitted output row).
//!
//! One group is folded at a time, [`CHUNK_ROWS`] rows a step, by an aggregate over the argument columns alone. The
//! grouping columns come from the group's representative row, so keys that are equal but not identical (collated
//! strings) stay one group.
//!
//! The input Δ of an epoch is held until the barrier and evaluated as one, so a retraction that arrives before its
//! insertion in the same epoch is not late. The held batches are charged to the task's reservation and do not
//! spill. Only the keys the Δ touches are read. Writes stay in the [`Overlay`] until a checkpoint barrier commits
//! them.
//!
//! [`lower`] makes the operator's [`StreamRecomputeSpec`] from its plan node.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, UInt32Array, new_empty_array,
};
use arrow_schema::{Schema, SchemaRef};
use arrow_select::take::take;
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_exec::aggregate::AggregateSpec;
use krishiv_exec::aggregate::keyed_state::{KeyedAggregate, Reserve};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::ivm::recompute::{Group, RecomputeGroups};
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::rows::row_value::{decode_rows, encode_row};
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_kernels::hash::routing::EMPTY_KEY_GROUP;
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
    LAST_COMMIT, NO_TTL, Table, arrow_error, concat, corrupt, internal, own_group, weight_value,
};
use crate::join::overlay::Overlay;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};

pub mod lower;
#[cfg(test)]
mod tests;

/// Rows decoded and folded at a time.
const CHUNK_ROWS: usize = 8192;

/// A recomputed aggregate over a change stream: its input and its state.
#[derive(Debug, Clone)]
pub struct StreamRecomputeSpec {
    /// The operator's id in the query.
    pub operator: StateOperatorId,
    /// The aggregate over the input: final output, no spill.
    pub aggregate: AggregateSpec,
    /// The types of `aggregate.group_by`.
    pub key_types: Vec<DataType>,
    /// `krishiv.ivm.lateRetraction`.
    pub late: LateRetraction,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The snapshots to start from; empty for a new query.
    pub restore: Vec<StateSnapshot>,
}

/// The streaming recompute operator.
#[derive(Debug)]
pub struct StreamRecomputeGroups {
    spec: StreamRecomputeSpec,
    /// The output: the grouping columns, then the values.
    schema: SchemaRef,
    /// A stored row: the grouping columns, then the argument columns.
    stored: SchemaRef,
    /// The argument columns of the input (arguments and filters), each once.
    args: Vec<usize>,
    arg_schema: SchemaRef,
    /// The aggregates over `arg_schema`, without grouping columns.
    evaluator: KeyedAggregate,
}

/// One task's state.
struct RecomputeTask {
    groups: Range<u32>,
    memory: Reservation,
    epoch: Option<EpochId>,
    rows: Table,
    out: Table,
    /// The epoch's input Δ.
    pending: Vec<Batch>,
    pending_bytes: usize,
    /// The retracted weight `warn_drop` dropped.
    late_dropped: u64,
    /// The global group's row was looked at once.
    seeded: bool,
}

fn task_of(local: &mut LocalState) -> Result<&mut RecomputeTask> {
    local
        .downcast_mut::<RecomputeTask>()
        .ok_or_else(|| internal("a stream recompute was given another operator's state"))
}

impl RecomputeTask {
    /// Loads the stored rows and output rows of `keys`, the waiting writes over the committed ones.
    async fn load(
        &mut self,
        keys: &BTreeMap<Vec<u8>, KeyGroup>,
        state: &mut RecomputeGroups,
    ) -> Result<()> {
        for (norm_key, &group) in keys {
            for (state_key, weight) in self.rows.entries(norm_key, group).await? {
                state.load_row(state_key, weight);
            }
        }
        let mut wanted = Vec::new();
        for (norm_key, &group) in keys {
            let key = encode_key(group, norm_key);
            match self.out.overlay.get(&key) {
                Some(Some(value)) => load_out(state, norm_key, value)?,
                Some(None) => {}
                None => wanted.push((norm_key, key)),
            }
        }
        if wanted.is_empty() {
            return Ok(());
        }
        let refs: Vec<KeyRef<'_>> = wanted.iter().map(|(_, key)| KeyRef(key)).collect();
        let found = self.out.handle.multi_get(&refs, LAST_COMMIT).await?;
        if found.len() != wanted.len() {
            return Err(internal(format!(
                "{} state values for {} keys",
                found.len(),
                wanted.len()
            )));
        }
        for ((norm_key, _), value) in wanted.iter().zip(&found) {
            if let Some(value) = value {
                load_out(state, norm_key, value)?;
            }
        }
        Ok(())
    }

    fn settle_memory(&mut self) {
        let held =
            self.pending_bytes + self.rows.overlay.held_bytes() + self.out.overlay.held_bytes();
        self.memory.shrink(self.memory.size().saturating_sub(held));
    }
}

fn load_out(state: &mut RecomputeGroups, norm_key: &[u8], value: &[u8]) -> Result<()> {
    match value.split_first() {
        Some((&NO_TTL, row)) => {
            state.load_out(norm_key.to_vec(), row.to_vec());
            Ok(())
        }
        _ => Err(corrupt("a recompute output row without its flag byte")),
    }
}

fn encode(columns: &[ArrayRef], row: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    encode_row(columns, row, &mut bytes).map_err(|e| internal(e.to_string()))?;
    Ok(bytes)
}

impl StreamRecomputeGroups {
    /// The operator of `spec`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a column the input does not have or a grouping type that is never a key; the errors of
    /// [`KeyedAggregate::new`].
    pub fn new(spec: StreamRecomputeSpec) -> Result<Self> {
        if spec.key_types.len() != spec.aggregate.group_by.len() {
            return Err(internal(format!(
                "a stream recompute has {} grouping columns and {} types for them",
                spec.aggregate.group_by.len(),
                spec.key_types.len()
            )));
        }
        // Fails here, not in the first epoch, for types that cannot be keys.
        RecomputeGroups::new(spec.operator.0, &spec.key_types)?;
        let schema = Arc::clone(KeyedAggregate::new(spec.aggregate.clone())?.output_schema());

        let mut args: Vec<usize> = Vec::new();
        let mut inner = spec.aggregate.clone();
        for call in &mut inner.aggregates {
            for column in call.args.iter_mut().chain(call.mask.as_mut()) {
                let at = args.iter().position(|c| c == column);
                *column = at.unwrap_or_else(|| {
                    args.push(*column);
                    args.len() - 1
                });
            }
        }
        let field = |column: &usize| {
            let field = spec.aggregate.input.fields().get(*column).cloned();
            field.ok_or_else(|| {
                internal(format!(
                    "a stream recompute reads column {column}, which its input does not have"
                ))
            })
        };
        let arg_fields = args.iter().map(field).collect::<Result<Vec<_>>>()?;
        let mut stored = spec
            .aggregate
            .group_by
            .iter()
            .map(field)
            .collect::<Result<Vec<_>>>()?;
        stored.extend(arg_fields.iter().cloned());
        let arg_schema: SchemaRef = Arc::new(Schema::new(arg_fields));
        inner.input = Arc::clone(&arg_schema);
        inner.group_by.clear();
        inner.spill = None;
        let evaluator = KeyedAggregate::new(inner)?;
        Ok(Self {
            schema,
            stored: Arc::new(Schema::new(stored)),
            args,
            arg_schema,
            evaluator,
            spec,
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

    async fn start(&self, ctx: &StreamTaskContext) -> Result<RecomputeTask> {
        let names = RecomputeGroups::new(self.spec.operator.0, &self.spec.key_types)?;
        let rows = self
            .open(ctx.query, names.groups_state_name(), &ctx.key_groups)
            .await?;
        let out = self
            .open(ctx.query, names.out_state_name(), &ctx.key_groups)
            .await?;
        Ok(RecomputeTask {
            groups: ctx.key_groups.clone(),
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            rows,
            out,
            pending: Vec::new(),
            pending_bytes: 0,
            late_dropped: 0,
            seeded: false,
        })
    }

    fn hold(&self, batch: &Batch, task: &mut RecomputeTask) -> Result<OperatorOutput> {
        if task.epoch.is_none() {
            return Err(internal(
                "a stream recompute got a batch before an epoch began",
            ));
        }
        let columns = self.spec.aggregate.input.fields().len();
        if batch.data().num_columns() != columns {
            return Err(internal(format!(
                "a stream recompute of {columns} columns got {}",
                batch.data().num_columns()
            )));
        }
        let bytes = batch.data().get_array_memory_size() + batch.data().num_rows() * 8;
        if task.memory.try_grow(bytes).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        task.pending_bytes += bytes;
        task.pending.push(batch.clone());
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    /// The epoch's Δ as grouping columns, argument columns and weights.
    fn delta(&self, pending: &[Batch]) -> Result<(Vec<ArrayRef>, Vec<ArrayRef>, Vec<i64>)> {
        let fields = self.spec.aggregate.input.fields();
        let (columns, weights) = if pending.is_empty() {
            let empty = fields.iter().map(|f| new_empty_array(f.data_type()));
            (empty.collect(), Vec::new())
        } else {
            concat(pending, fields.len())?
        };
        let pick = |ordinals: &[usize]| {
            let column = |&c: &usize| {
                let column = columns.get(c).cloned();
                column.ok_or_else(|| internal(format!("a stream recompute has no column {c}")))
            };
            ordinals.iter().map(column).collect::<Result<Vec<_>>>()
        };
        let group = pick(&self.spec.aggregate.group_by)?;
        let args = pick(&self.args)?;
        Ok((group, args, weights))
    }

    /// Integrates the epoch's Δ into the overlay and returns the changes of the output rows. `touch_global` evaluates
    /// the group of an aggregate without grouping columns even when no row touches it.
    async fn evaluate(
        &self,
        task: &mut RecomputeTask,
        touch_global: bool,
    ) -> Result<Option<Batch>> {
        let (group, args, weights) = self.delta(&task.pending)?;
        let mut state = RecomputeGroups::new(self.spec.operator.0, &self.spec.key_types)?;
        let num_rows = weights.len();
        let norm = state.encoder().encode(&group, num_rows)?;
        let groups = state.encoder().key_groups(&group, num_rows)?;
        let mut keys = BTreeMap::new();
        for (norm_key, group) in norm.into_iter().zip(groups) {
            keys.insert(norm_key, own_group(group, &task.groups)?);
        }
        if touch_global {
            let empty = u16::try_from(EMPTY_KEY_GROUP)
                .map_err(|_| internal("the empty key's group is out of range"))?;
            keys.insert(Vec::new(), own_group(empty, &task.groups)?);
        }
        task.load(&keys, &mut state).await?;
        // Released by `settle_memory`.
        let loaded = state.groups().map(|(key, _)| key.len() + 64).sum();
        task.memory.try_grow(loaded)?;
        let delta = state.prepare(&group, &args, &weights, self.spec.late)?;
        let output = state.apply(&delta, touch_global, |group| {
            self.evaluate_group(group, &mut task.memory)
        })?;

        // What changed: the weight of every row of the Δ and the output row of every key.
        let mut rows = Vec::new();
        for (norm_key, row, _) in delta.rows() {
            let group = keys
                .get(norm_key)
                .ok_or_else(|| internal("a recompute Δ row of a key that was not loaded"))?;
            let state_key = [norm_key, row].concat();
            rows.push((encode_key(*group, &state_key), state.weight(&state_key)));
        }
        let out: Vec<(Bytes, Option<Bytes>)> = keys
            .iter()
            .map(|(norm_key, &group)| {
                let value = state
                    .out_row(norm_key)
                    .map(|row| [&[NO_TTL][..], row].concat().into());
                (encode_key(group, norm_key), value)
            })
            .collect();

        let bytes: usize = rows
            .iter()
            .map(|(key, weight)| Overlay::entry_bytes(key, &weight_value(*weight)))
            .chain(out.iter().map(|(key, value)| {
                Overlay::entry_bytes(key, value.as_ref().unwrap_or(&Bytes::new()))
            }))
            .sum();
        // The barrier cannot ask the driver to wait, so this is a hard failure of the epoch.
        task.memory.try_grow(bytes)?;
        for (key, weight) in rows {
            task.rows.set_weight(key, weight);
        }
        for (key, value) in out {
            match value {
                Some(value) => task.out.overlay.put(key, value),
                None => task.out.overlay.delete(key),
            }
        }
        task.late_dropped += delta.late_retractions_dropped();
        task.pending.clear();
        task.pending_bytes = 0;
        task.seeded = true;
        task.settle_memory();

        if output.is_empty() {
            return Ok(None);
        }
        let values: Vec<&[u8]> = output.iter().map(|row| row.row.as_slice()).collect();
        let columns = decode_rows(self.schema.fields(), &values)
            .map_err(|e| corrupt(format!("a recompute output row could not be decoded: {e}")))?;
        let data = RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(|e| {
            internal(format!(
                "a stream recompute could not build its output: {e}"
            ))
        })?;
        let weights = Int64Array::from_iter_values(output.iter().map(|row| row.weight));
        Ok(Some(Batch::with_weights(data, Weights::Column(weights))?))
    }

    /// The output row of `group`, as a `RowValue`.
    fn evaluate_group(&self, group: &Group<'_>, memory: &mut Reservation) -> Result<Vec<u8>> {
        let base = memory.size();
        let mut refused = None;
        let result = self.evaluate_rows(group, &mut |bytes| {
            let (wanted, size) = (base.saturating_add(bytes), memory.size());
            if wanted <= size {
                return true;
            }
            match memory.try_grow(wanted - size) {
                Ok(()) => true,
                Err(error) => {
                    refused = Some(error);
                    false
                }
            }
        });
        memory.shrink(memory.size().saturating_sub(base));
        // The barrier cannot ask the driver to wait, so a refusal is a hard failure of the epoch.
        match (result?, refused) {
            (Some(row), _) => Ok(row),
            (None, Some(error)) => Err(error.into()),
            (None, None) => Err(internal("an aggregate stopped without a refused request")),
        }
    }

    /// [`Self::evaluate_group`] under `reserve`; `None` when it refused.
    fn evaluate_rows(&self, group: &Group<'_>, reserve: Reserve<'_>) -> Result<Option<Vec<u8>>> {
        let mut state = None;
        let mut taken: Vec<u32> = Vec::new();
        for entries in group.rows.chunks(CHUNK_ROWS) {
            let columns = self.decode(entries)?;
            let args = columns.get(self.spec.key_types.len()..).unwrap_or_default();
            for (row, &(_, weight)) in (0u32..).zip(entries) {
                let mut left = usize::try_from(weight)
                    .map_err(|_| internal("a stored row with a negative weight"))?;
                while left > 0 {
                    let copies = left.min(CHUNK_ROWS - taken.len());
                    taken.extend(std::iter::repeat_n(row, copies));
                    left -= copies;
                    if taken.len() == CHUNK_ROWS
                        && !self.fold(args, &mut taken, &mut state, &mut *reserve)?
                    {
                        return Ok(None);
                    }
                }
            }
            if !taken.is_empty() && !self.fold(args, &mut taken, &mut state, &mut *reserve)? {
                return Ok(None);
            }
        }
        let state = match state {
            Some(state) => state,
            // An aggregate without grouping columns, of no rows.
            None => {
                let empty = Batch::new(RecordBatch::new_empty(Arc::clone(&self.arg_schema)));
                match self.evaluator.partial(&empty, &mut *reserve)? {
                    Some(state) => state,
                    None => return Ok(None),
                }
            }
        };
        let held = state.get_array_memory_size();
        let mut reserve = |bytes: usize| reserve(bytes.saturating_add(held));
        let Some(values) = self.evaluator.finish(&state, &mut reserve)? else {
            return Ok(None);
        };
        let mut columns = self.representative(group)?;
        columns.extend(values.columns().iter().cloned());
        encode(&columns, 0).map(Some)
    }

    /// Folds the rows `taken` of `args` onto `state` and empties `taken`; `false` when `reserve` refused.
    fn fold(
        &self,
        args: &[ArrayRef],
        taken: &mut Vec<u32>,
        state: &mut Option<RecordBatch>,
        reserve: Reserve<'_>,
    ) -> Result<bool> {
        let rows = UInt32Array::from(std::mem::take(taken));
        let columns = args
            .iter()
            .map(|column| take(column, &rows, None))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| arrow_error(&e))?;
        // `count(*)` has no argument column.
        let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
        let batch =
            RecordBatch::try_new_with_options(Arc::clone(&self.arg_schema), columns, &options)
                .map_err(|e| arrow_error(&e))?;
        let old = state.take();
        let held = batch.get_array_memory_size()
            + old.as_ref().map_or(0, RecordBatch::get_array_memory_size);
        let mut reserve = |bytes: usize| reserve(bytes.saturating_add(held));
        let Some(new) = self.evaluator.partial(&Batch::new(batch), &mut reserve)? else {
            return Ok(false);
        };
        *state = match old {
            None => Some(new),
            Some(old) => self.evaluator.merge(&old, &new, &mut reserve)?,
        };
        Ok(state.is_some())
    }

    /// The columns of stored rows: grouping columns, then arguments.
    fn decode(&self, entries: &[(&[u8], i64)]) -> Result<Vec<ArrayRef>> {
        let values: Vec<&[u8]> = entries.iter().map(|(row, _)| *row).collect();
        decode_rows(self.stored.fields(), &values)
            .map_err(|e| corrupt(format!("a stored recompute row could not be decoded: {e}")))
    }

    /// The grouping columns of the output row, one row each: those of the last emitted row while a stored row still
    /// has them, else those of the first stored row.
    fn representative(&self, group: &Group<'_>) -> Result<Vec<ArrayRef>> {
        let keys = self.spec.key_types.len();
        if keys == 0 {
            return Ok(Vec::new());
        }
        let first = self.decode(group.rows.get(..1).unwrap_or_default())?;
        let first = first.get(..keys).unwrap_or_default().to_vec();
        let Some(previous) = group.previous else {
            return Ok(first);
        };
        let previous = decode_rows(self.schema.fields(), &[previous])
            .map_err(|e| corrupt(format!("a recompute output row could not be decoded: {e}")))?;
        let previous = previous.get(..keys).unwrap_or_default();
        let wanted = encode(previous, 0)?;
        if encode(&first, 0)? == wanted {
            return Ok(first);
        }
        for entries in group.rows.chunks(CHUNK_ROWS) {
            let columns = self.decode(entries)?;
            let columns = columns.get(..keys).unwrap_or_default();
            for row in 0..entries.len() {
                if encode(columns, row)? == wanted {
                    return Ok(previous.to_vec());
                }
            }
        }
        Ok(first)
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut RecomputeTask) -> Result<EmitStep> {
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream recompute in {:?}",
                frame.epoch.0, task.epoch
            )));
        }
        // An aggregate without grouping columns has its row before any input too.
        let touch_global = self.spec.key_types.is_empty()
            && !task.seeded
            && task.groups.contains(&EMPTY_KEY_GROUP);
        if (!task.pending.is_empty() || touch_global)
            && let Some(output) = self.evaluate(task, touch_global).await?
        {
            return Ok(EmitStep::Batch(output));
        }
        if frame.kind == BarrierKind::EpochOnly {
            return Ok(EmitStep::Done(None));
        }
        let mut snapshots = Vec::with_capacity(2);
        for table in [&mut task.rows, &mut task.out] {
            snapshots.push(table.commit(frame.epoch).await?);
        }
        task.settle_memory();
        Ok(EmitStep::Done(Some(snapshots)))
    }
}

impl StreamStateOp for StreamRecomputeGroups {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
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
