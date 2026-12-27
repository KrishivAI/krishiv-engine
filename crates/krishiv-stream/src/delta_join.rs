// SPDX-License-Identifier: Apache-2.0
//! [`StreamDeltaJoin`]: the inner equi-join of two or more changing inputs, kept up to date (0.4 M1).
//!
//! Every input has one arrangement, its rows by join key with their weights. The rows of an epoch are held until its
//! barrier; there `Δ(R₁ ⋈ … ⋈ Rₙ)` is computed from the epoch's changes and the arrangements of the keys they touch,
//! and the changes are added to the arrangements. The output is a change set too: a row and its retraction may both be
//! in one batch, so a consumer adds the weights up.
//!
//! The writes are held in memory until a checkpoint barrier commits them. They cannot be spilled: a task that has no
//! room for an epoch's changes asks for memory before it takes the batch.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, UInt32Array, new_empty_array,
};
use arrow_schema::{Fields, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::ivm::arrangement::{Arrangement, JoinKey, delta_join, joined_columns};
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::{LocalState, OperatorOutput, Predicate, Result};
use krishiv_memory::Reservation;
use krishiv_state::key::encode_key;
use krishiv_state::{KeyGroup, StateBackend, StateNamespace, StateOperatorId, StateSnapshot};
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::EpochId;

use crate::context::StreamTaskContext;
use crate::ivm_state::{Table, arrow_error, concat, internal, own_group, weight_value};
use crate::join::overlay::Overlay;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};

pub mod lower;
#[cfg(test)]
mod tests;

/// One input of a [`StreamDeltaJoin`].
#[derive(Debug, Clone)]
pub struct DeltaJoinSide {
    /// The input's columns.
    pub schema: SchemaRef,
    /// The columns of the join key, in key order.
    pub keys: Vec<usize>,
    /// The columns the state stores and the join returns.
    pub projection: Vec<usize>,
}

/// What a [`StreamDeltaJoin`] is built from.
#[derive(Debug, Clone)]
pub struct StreamDeltaJoinSpec {
    /// The operator, for its state's names.
    pub operator: StateOperatorId,
    /// The inputs, at least two, each routed by its key columns.
    pub inputs: Vec<DeltaJoinSide>,
    /// For each key column, whether NULL joins NULL (`<=>`).
    pub null_safe: Vec<bool>,
    /// The rest of the join condition, over every input's projection in input order.
    pub residual: Option<Arc<dyn Predicate>>,
    /// The output: every input's projection in input order.
    pub schema: SchemaRef,
    /// What to do with a retraction of a row the state does not hold.
    pub late: LateRetraction,
    /// Where the state is kept.
    pub backend: Arc<dyn StateBackend>,
    /// The snapshots to start from; empty for a new query.
    pub restore: Vec<StateSnapshot>,
}

/// The incremental inner join (see the module).
#[derive(Debug)]
pub struct StreamDeltaJoin {
    spec: StreamDeltaJoinSpec,
    /// The key columns' types, the same in every input.
    keys: Vec<JoinKey>,
    /// Each input's stored columns.
    fields: Vec<Fields>,
}

/// One task's state.
struct Task {
    groups: Range<u32>,
    memory: Reservation,
    /// The epoch under way.
    epoch: Option<EpochId>,
    /// One arrangement's rows per input.
    tables: Vec<Table>,
    /// The epoch's batches, per input.
    pending: Vec<Vec<Batch>>,
    pending_bytes: usize,
    late_dropped: u64,
}

impl Task {
    /// Gives back the memory that neither held batches nor held writes use.
    fn settle_memory(&mut self) {
        let writes: usize = self.tables.iter().map(|t| t.overlay.held_bytes()).sum();
        let held = self.pending_bytes + writes;
        self.memory.shrink(self.memory.size().saturating_sub(held));
    }
}

/// One input's changes of an epoch, one row a change.
struct Changes {
    keys: Vec<ArrayRef>,
    rows: Vec<ArrayRef>,
    weights: Vec<i64>,
}

impl Changes {
    /// The changes at `rows`.
    fn take(&self, rows: &[u32]) -> Result<Self> {
        let index = UInt32Array::from(rows.to_vec());
        let take = |columns: &[ArrayRef]| -> Result<Vec<ArrayRef>> {
            columns
                .iter()
                .map(|c| {
                    arrow_select::take::take(c.as_ref(), &index, None).map_err(|e| arrow_error(&e))
                })
                .collect()
        };
        Ok(Self {
            keys: take(&self.keys)?,
            rows: take(&self.rows)?,
            weights: rows
                .iter()
                .filter_map(|&row| self.weights.get(row as usize).copied())
                .collect(),
        })
    }
}

/// What an epoch changed in one key group.
struct Touched {
    group: KeyGroup,
    /// The join keys, encoded.
    keys: BTreeSet<Vec<u8>>,
    /// Each input's rows, by their place in its [`Changes`].
    rows: Vec<Vec<u32>>,
}

/// The change of the join in one epoch, before the residual condition.
#[derive(Default)]
struct Joined {
    batches: Vec<RecordBatch>,
    weights: Vec<i64>,
}

impl StreamDeltaJoin {
    /// The operator for `spec`.
    ///
    /// # Errors
    /// Fewer than two inputs, a column that does not exist, key columns that differ in number or type between the
    /// inputs, or a key type that cannot be a state key.
    pub fn new(spec: StreamDeltaJoinSpec) -> Result<Self> {
        if spec.inputs.len() < 2 {
            return Err(internal(format!(
                "a stream delta join has {} inputs, at least two are needed",
                spec.inputs.len()
            )));
        }
        let mut keys: Option<Vec<DataType>> = None;
        let mut fields = Vec::with_capacity(spec.inputs.len());
        for (i, side) in spec.inputs.iter().enumerate() {
            let columns = side.schema.fields();
            let field = |column: &usize| {
                columns.get(*column).ok_or_else(|| {
                    internal(format!(
                        "input {i} of a stream delta join has no column {column}"
                    ))
                })
            };
            let types = side
                .keys
                .iter()
                .map(|k| Ok(DataType::from_arrow_field(field(k)?)?))
                .collect::<Result<Vec<_>>>()?;
            if types.len() != spec.null_safe.len() || keys.as_ref().is_some_and(|k| *k != types) {
                return Err(internal(format!(
                    "the key columns of input {i} of a stream delta join do not match the others: {types:?}"
                )));
            }
            keys.get_or_insert(types);
            fields.push(
                side.projection
                    .iter()
                    .map(|c| Ok(Arc::clone(field(c)?)))
                    .collect::<Result<Vec<_>>>()?
                    .into(),
            );
        }
        let keys = keys
            .unwrap_or_default()
            .into_iter()
            .zip(&spec.null_safe)
            .map(|(data_type, &null_safe)| JoinKey {
                data_type,
                null_safe,
            })
            .collect();
        let width: usize = fields.iter().map(|f: &Fields| f.len()).sum();
        if width != spec.schema.fields().len() {
            return Err(internal(format!(
                "a stream delta join returns {width} columns, its schema has {}",
                spec.schema.fields().len()
            )));
        }
        let join = Self { spec, keys, fields };
        // A key type without an encoding fails here and not in the first epoch.
        join.arrangements()?;
        Ok(join)
    }

    /// How many retractions of rows the state did not hold this task has dropped.
    ///
    /// # Errors
    /// `local` is not this operator's state.
    pub fn late_dropped(&self, local: &mut LocalState) -> Result<u64> {
        Ok(task_of(local)?.late_dropped)
    }

    /// Every input's arrangement, empty.
    fn arrangements(&self) -> Result<Vec<Arrangement>> {
        (0..self.spec.inputs.len())
            .map(|input| Arrangement::new(self.spec.operator.0, input, 0, &self.keys))
            .collect()
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<Task> {
        let mut tables = Vec::with_capacity(self.spec.inputs.len());
        for arrangement in self.arrangements()? {
            let namespace = StateNamespace {
                query: ctx.query,
                operator: self.spec.operator,
                name: arrangement.state_name().to_owned().into(),
            };
            let backend = self.spec.backend.as_ref();
            tables
                .push(Table::open(backend, &self.spec.restore, namespace, &ctx.key_groups).await?);
        }
        Ok(Task {
            groups: ctx.key_groups.clone(),
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            pending: vec![Vec::new(); tables.len()],
            tables,
            pending_bytes: 0,
            late_dropped: 0,
        })
    }

    /// Holds `batch` until the barrier.
    fn hold(&self, input: u32, batch: &Batch, task: &mut Task) -> Result<OperatorOutput> {
        if task.epoch.is_none() {
            return Err(internal(
                "a batch reached a stream delta join before its epoch started",
            ));
        }
        let (Some(side), Some(pending)) = (
            self.spec.inputs.get(input as usize),
            task.pending.get_mut(input as usize),
        ) else {
            return Err(internal(format!(
                "a stream delta join has no input {input}"
            )));
        };
        if batch.data().num_columns() != side.schema.fields().len() {
            return Err(internal(format!(
                "input {input} of a stream delta join sent {} columns, not {}",
                batch.data().num_columns(),
                side.schema.fields().len()
            )));
        }
        if batch.data().num_rows() == 0 {
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        let bytes = batch.data().get_array_memory_size() + batch.data().num_rows() * 8;
        if task.memory.try_grow(bytes).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        pending.push(batch.clone());
        task.pending_bytes += bytes;
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    /// The held changes of `input`: its key columns, its stored columns and the weights.
    fn changes(&self, input: usize, pending: &[Batch]) -> Result<Changes> {
        let side = self
            .spec
            .inputs
            .get(input)
            .ok_or_else(|| internal(format!("a stream delta join has no input {input}")))?;
        let (columns, weights) = if pending.is_empty() {
            let empty = side
                .schema
                .fields()
                .iter()
                .map(|f| new_empty_array(f.data_type()));
            (empty.collect(), Vec::new())
        } else {
            concat(pending, side.schema.fields().len())?
        };
        let pick = |of: &[usize]| -> Vec<ArrayRef> {
            of.iter().filter_map(|&c| columns.get(c).cloned()).collect()
        };
        Ok(Changes {
            keys: pick(&side.keys),
            rows: pick(&side.projection),
            weights,
        })
    }

    /// The key groups and keys `changes` touch.
    fn touched(&self, changes: &[Changes], groups: &Range<u32>) -> Result<BTreeMap<u16, Touched>> {
        let mut touched = BTreeMap::new();
        let arrangements = self.arrangements()?;
        for (input, (change, arrangement)) in changes.iter().zip(&arrangements).enumerate() {
            let rows = change.weights.len();
            if rows == 0 {
                continue;
            }
            let keys = arrangement.encoder().encode(&change.keys, rows)?;
            let key_groups = arrangement.encoder().key_groups(&change.keys, rows)?;
            for (row, (key, raw)) in (0u32..).zip(keys.into_iter().zip(key_groups)) {
                let entry = match touched.entry(raw) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => entry.insert(Touched {
                        group: own_group(raw, groups)?,
                        keys: BTreeSet::new(),
                        rows: vec![Vec::new(); changes.len()],
                    }),
                };
                entry.keys.insert(key);
                if let Some(rows) = entry.rows.get_mut(input) {
                    rows.push(row);
                }
            }
        }
        Ok(touched)
    }

    /// The join's change for the held batches, which it adds to the state; `None` when no row changed.
    async fn evaluate(&self, task: &mut Task) -> Result<Option<Batch>> {
        let changes = task
            .pending
            .iter()
            .enumerate()
            .map(|(input, pending)| self.changes(input, pending))
            .collect::<Result<Vec<_>>>()?;
        let order: Vec<usize> = (0..changes.len()).collect();
        let mut joined = Joined::default();
        let mut writes: Vec<Vec<(Bytes, i64)>> = vec![Vec::new(); changes.len()];
        let mut late_dropped = 0;
        for (raw, touched) in self.touched(&changes, &task.groups)? {
            let mut arrangements = self.arrangements()?;
            for (arrangement, table) in arrangements.iter_mut().zip(&mut task.tables) {
                for key in &touched.keys {
                    for (row, weight) in table.entries(key, touched.group).await? {
                        arrangement.load_row(row, weight);
                    }
                }
            }
            let mut deltas = Vec::with_capacity(changes.len());
            for ((change, rows), arrangement) in
                changes.iter().zip(&touched.rows).zip(&arrangements)
            {
                let part = change.take(rows)?;
                let delta =
                    arrangement.prepare(&part.keys, &part.rows, &part.weights, self.spec.late)?;
                late_dropped += delta.late_retractions_dropped();
                deltas.push(delta);
            }
            let rows = delta_join(
                &mut arrangements.iter_mut().collect::<Vec<_>>(),
                &deltas.iter().collect::<Vec<_>>(),
                &order,
            )?;
            if !rows.is_empty() {
                let inputs: Vec<&Arrangement> = arrangements.iter().collect();
                let (columns, weights) = joined_columns(&rows, &inputs, &self.fields, raw)?;
                // A join that only counts returns no columns, so the row count is given.
                let options = RecordBatchOptions::new().with_row_count(Some(weights.len()));
                let schema = Arc::clone(&self.spec.schema);
                joined.batches.push(
                    RecordBatch::try_new_with_options(schema, columns, &options)
                        .map_err(|e| arrow_error(&e))?,
                );
                joined.weights.extend(weights);
            }
            for ((delta, arrangement), writes) in deltas.iter().zip(&arrangements).zip(&mut writes)
            {
                for (key, row, _) in delta.rows() {
                    let state_key = [key, row].concat();
                    writes.push((
                        encode_key(touched.group, &state_key),
                        arrangement.weight(&state_key),
                    ));
                }
            }
        }
        // The output may fail on its residual condition, so the state is written after it.
        let output = self.output(joined)?;
        let bytes = writes
            .iter()
            .flatten()
            .map(|(key, weight)| Overlay::entry_bytes(key, &weight_value(*weight)))
            .sum();
        task.memory.try_grow(bytes)?;
        for (table, writes) in task.tables.iter_mut().zip(writes) {
            for (key, weight) in writes {
                table.set_weight(key, weight);
            }
        }
        task.late_dropped += late_dropped;
        for pending in &mut task.pending {
            pending.clear();
        }
        task.pending_bytes = 0;
        task.settle_memory();
        Ok(output)
    }

    /// The rows of `joined` that pass the residual condition.
    fn output(&self, joined: Joined) -> Result<Option<Batch>> {
        if joined.batches.is_empty() {
            return Ok(None);
        }
        let mut data = arrow_select::concat::concat_batches(&self.spec.schema, &joined.batches)
            .map_err(|e| arrow_error(&e))?;
        let mut weights = Int64Array::from(joined.weights);
        if let Some(residual) = &self.spec.residual {
            // A NULL condition is no match, as in a WHERE; the filter drops both.
            let mask = residual.evaluate(&data)?;
            data = arrow_select::filter::filter_record_batch(&data, &mask)
                .map_err(|e| arrow_error(&e))?;
            let kept =
                arrow_select::filter::filter(&weights, &mask).map_err(|e| arrow_error(&e))?;
            weights = Int64Array::from(kept.to_data());
        }
        if data.num_rows() == 0 {
            return Ok(None);
        }
        Ok(Some(Batch::with_weights(data, Weights::Column(weights))?))
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut Task) -> Result<EmitStep> {
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream delta join in {:?}",
                frame.epoch.0, task.epoch
            )));
        }
        if task.pending.iter().any(|p| !p.is_empty())
            && let Some(output) = self.evaluate(task).await?
        {
            return Ok(EmitStep::Batch(output));
        }
        if frame.kind == BarrierKind::EpochOnly {
            return Ok(EmitStep::Done(None));
        }
        let mut snapshots = Vec::with_capacity(task.tables.len());
        for table in &mut task.tables {
            snapshots.push(table.commit(frame.epoch).await?);
        }
        task.settle_memory();
        Ok(EmitStep::Done(Some(snapshots)))
    }
}

fn task_of(local: &mut LocalState) -> Result<&mut Task> {
    local
        .downcast_mut::<Task>()
        .ok_or_else(|| internal("a stream delta join was given another operator's state"))
}

impl StreamStateOp for StreamDeltaJoin {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.spec.schema)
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

    fn process(&self, input: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        self.hold(input, batch, task_of(local)?)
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

    /// Nothing: the held changes and the writes since the last checkpoint must stay readable.
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}
