// SPDX-License-Identifier: Apache-2.0
//! [`StreamDeltaJoin`]: the inner join of two or more changing inputs, kept up to date (0.4 M1).
//!
//! Every input has one arrangement, its rows by join key with their weights. The rows of an epoch are held until its
//! barrier; there `Δ(R₁ ⋈ … ⋈ Rₙ)` is computed from the epoch's changes and the arrangements of the keys they touch,
//! and the changes are added to the arrangements. The output is a change set too: a row and its retraction may both be
//! in one batch, so a consumer adds the weights up.
//!
//! Two inputs may have no key at all (a cross join, or a join on a condition alone): one task then has every row, and
//! `pairs.rs` makes the change chunk by chunk.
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
use krishiv_exec::ivm::weighted::{LateRetraction, PreparedDelta};
use krishiv_exec::{LocalState, OperatorOutput, Predicate, Result};
use krishiv_memory::Reservation;
use krishiv_state::key::encode_key;
use krishiv_state::{KeyGroup, StateBackend, StateHandle, StateOperatorId, StateSnapshot};
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::EpochId;

use crate::context::StreamTaskContext;
use crate::ivm_state::{
    Evaluated, Table, arrow_error, concat, epoch_scratch, internal, own_group, refused, resize,
    take_dropped, weight_value,
};
use crate::join::overlay::Overlay;
use crate::late_rows::LateRows;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, StatePlace, open_state};

pub mod lower;
mod pairs;
#[cfg(test)]
mod tests;

/// What a joined row takes besides its bytes: its vectors and its weight.
const ROW_BYTES: usize = 128;

/// What a row takes in a column besides its bytes: a view or a fixed-width value.
const COLUMN_BYTES: usize = 16;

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
    /// The slots of the operator's states.
    pub layout: OperatorLayout,
    /// The snapshots to start from; empty for a new query.
    pub restore: Option<RestoreFrom>,
}

/// The incremental inner join (see the module).
#[derive(Debug)]
pub struct StreamDeltaJoin {
    pub(crate) spec: StreamDeltaJoinSpec,
    /// The key columns' types, the same in every input.
    keys: Vec<JoinKey>,
    /// Each input's stored columns.
    pub(crate) fields: Vec<Fields>,
}

/// One task's state.
pub(crate) struct Task {
    /// The operator's state, for every table.
    pub(crate) handle: Box<dyn StateHandle>,
    released: ReleasedThrough,
    pub(crate) groups: Range<u32>,
    pub(crate) memory: Reservation,
    /// The epoch under way.
    pub(crate) epoch: Option<EpochId>,
    /// One arrangement's rows per input; a match join adds its counts behind them.
    pub(crate) tables: Vec<Table>,
    /// The epoch's batches, per input.
    pending: Vec<Vec<Batch>>,
    pending_bytes: usize,
    pub(crate) late_dropped: u64,
}

/// New weights by state key, for one table.
pub(crate) type Writes = Vec<(Bytes, i64)>;

impl Task {
    /// The bytes of the held batches and of the writes since the last checkpoint.
    fn held_bytes(&self) -> usize {
        let writes: usize = self.tables.iter().map(|t| t.overlay.held_bytes()).sum();
        self.pending_bytes + writes
    }

    /// Ends an evaluation the pool refused `missing` bytes for.
    pub(crate) fn refused(&mut self, missing: usize) -> Evaluated {
        let held = self.held_bytes();
        refused(&mut self.memory, held, missing)
    }

    /// Charges what the held changes need before any state is read; returns the bytes when the pool refuses them.
    pub(crate) fn charge_epoch(&mut self) -> Option<usize> {
        let rows = self.pending.iter().flatten().map(Batch::num_rows).sum();
        self.charge(epoch_scratch(self.pending_bytes, rows))
    }

    /// Charges `bytes`; returns them when the pool refuses.
    pub(crate) fn charge(&mut self, bytes: usize) -> Option<usize> {
        self.memory.try_grow(bytes).is_err().then_some(bytes)
    }

    /// Gives back the memory that neither held batches nor held writes use.
    fn settle_memory(&mut self) {
        let held = self.held_bytes();
        self.memory.shrink(self.memory.size().saturating_sub(held));
    }

    /// Whether the epoch has changes that no output shows yet.
    pub(crate) fn has_pending(&self) -> bool {
        self.pending.iter().any(|p| !p.is_empty())
    }

    /// Writes an evaluated epoch, `writes` in table order, and lets go of its batches. The [`write_bytes`] of the
    /// writes are charged already.
    pub(crate) fn apply(&mut self, writes: Vec<Writes>, late_dropped: u64) {
        for (table, writes) in self.tables.iter_mut().zip(writes) {
            for (key, weight) in writes {
                table.set_weight(key, weight);
            }
        }
        self.late_dropped += late_dropped;
        for pending in &mut self.pending {
            pending.clear();
        }
        self.pending_bytes = 0;
        self.settle_memory();
    }

    /// Writes every table and commits them together.
    pub(crate) async fn commit(&mut self, epoch: EpochId) -> Result<Vec<StateSnapshot>> {
        let handle = self.handle.as_mut();
        for table in &mut self.tables {
            table.stage(handle);
        }
        let snapshot = self.released.commit(handle, epoch).await?;
        self.settle_memory();
        Ok(vec![snapshot])
    }
}

/// What `writes` to the state at `place` take once they are in the overlay.
pub(crate) fn write_bytes(place: StatePlace, writes: &[(Bytes, i64)]) -> usize {
    writes
        .iter()
        .map(|(key, weight)| Overlay::entry_bytes(key, &weight_value(place, *weight)))
        .sum()
}

/// The most rows a join of `deltas` with `arrangements` builds, and the bytes of the stored rows they are made of.
///
/// A key's change is the join of its rows after the epoch less that of its rows before, so with `b` rows before and
/// at most `a = b + Δ` after, it has at most `Π a − Π b` rows; the bytes follow the same way.
pub(crate) fn joined_size(
    arrangements: &[Arrangement],
    deltas: &[PreparedDelta],
) -> (usize, usize) {
    let mut changed: BTreeMap<&[u8], Vec<(usize, usize)>> = BTreeMap::new();
    for (input, delta) in deltas.iter().enumerate() {
        for (key, row, _) in delta.rows() {
            let sizes = changed
                .entry(key)
                .or_insert_with(|| vec![(0, 0); deltas.len()]);
            if let Some((rows, bytes)) = sizes.get_mut(input) {
                *rows += 1;
                *bytes += row.len();
            }
        }
    }
    let product = |sizes: &[(usize, usize)]| {
        sizes
            .iter()
            .fold((1_usize, 0_usize), |(rows, bytes), &(n, size)| {
                let bytes = bytes.saturating_mul(n);
                (
                    rows.saturating_mul(n),
                    bytes.saturating_add(rows.saturating_mul(size)),
                )
            })
    };
    let (mut rows, mut bytes) = (0_usize, 0_usize);
    for (key, mut sizes) in changed {
        let before: Vec<(usize, usize)> = arrangements
            .iter()
            .map(|arrangement| {
                let stored = arrangement.probe(key);
                stored.fold((0, 0), |(n, size), (row, _)| (n + 1, size + row.len()))
            })
            .collect();
        for (size, (n, stored)) in sizes.iter_mut().zip(&before) {
            size.0 += n;
            size.1 += stored;
        }
        let (after, before) = (product(&sizes), product(&before));
        rows = rows.saturating_add(after.0.saturating_sub(before.0));
        bytes = bytes.saturating_add(after.1.saturating_sub(before.1));
    }
    (rows, bytes)
}

/// What a join takes while it builds `rows` rows of `width` columns from `bytes` of stored rows: the rows as they are
/// joined, then their columns.
pub(crate) fn build_bytes(rows: usize, bytes: usize, width: usize) -> usize {
    rows.saturating_mul(ROW_BYTES + width.saturating_mul(COLUMN_BYTES))
        .saturating_add(bytes.saturating_mul(2))
}

/// The entries of the state at `place` that `delta` changes, with the weights `weight` gives them.
pub(crate) fn writes(
    delta: &PreparedDelta,
    place: StatePlace,
    group: KeyGroup,
    weight: impl Fn(&[u8]) -> i64,
) -> Writes {
    delta
        .rows()
        .map(|(key, row, _)| {
            let state_key = [key, row].concat();
            (
                encode_key(group, place.slot, &state_key),
                weight(&state_key),
            )
        })
        .collect()
}

/// One input's changes of an epoch, one row a change.
pub(crate) struct Changes {
    pub(crate) keys: Vec<ArrayRef>,
    pub(crate) rows: Vec<ArrayRef>,
    pub(crate) weights: Vec<i64>,
}

impl Changes {
    /// The changes at `rows`.
    pub(crate) fn take(&self, rows: &[u32]) -> Result<Self> {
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
pub(crate) struct Touched {
    pub(crate) group: KeyGroup,
    /// The join keys, encoded.
    pub(crate) keys: BTreeSet<Vec<u8>>,
    /// Each input's rows, by their place in its [`Changes`].
    pub(crate) rows: Vec<Vec<u32>>,
}

/// The change of the join in one epoch, before the residual condition.
#[derive(Default)]
pub(crate) struct Joined {
    pub(crate) batches: Vec<RecordBatch>,
    pub(crate) weights: Vec<i64>,
    /// The bytes of both.
    pub(crate) bytes: usize,
}

impl Joined {
    /// What [`StreamDeltaJoin::output`] takes on top: the batches joined, then the rows the residual keeps.
    pub(crate) fn output_bytes(&self) -> usize {
        2 * self.bytes
    }

    fn push(&mut self, batch: RecordBatch, weights: &[i64]) -> usize {
        let bytes = batch.get_array_memory_size() + size_of_val(weights);
        self.batches.push(batch);
        self.weights.extend_from_slice(weights);
        self.bytes += bytes;
        bytes
    }
}

impl StreamDeltaJoin {
    /// The operator for `spec`.
    ///
    /// # Errors
    /// Fewer than two inputs, more than two without a key, a column that does not exist, key columns that differ in
    /// number or type between the inputs, or a key type that cannot be a state key.
    pub fn new(spec: StreamDeltaJoinSpec) -> Result<Self> {
        let join = Self::over(spec)?;
        // A key type without an encoding, or a state without a slot, fails here and not in the first epoch.
        join.tables()?;
        Ok(join)
    }

    /// The operator of `spec` for a join that keeps states of its own: their names are not checked.
    ///
    /// # Errors
    /// As [`StreamDeltaJoin::new`], but for the states.
    pub(crate) fn over(spec: StreamDeltaJoinSpec) -> Result<Self> {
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
                .map(|k| DataType::from_arrow_field(field(k)?))
                .collect::<Result<Vec<_>>>()?;
            if types.len() != spec.null_safe.len()
                || keys.as_ref().is_some_and(|keys| {
                    // Field names and nullability inside a type do not change its encoding.
                    let mut pairs = keys.iter().zip(&types);
                    !pairs.all(|(a, b)| a.equals_structurally(b, true))
                })
            {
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
        if spec.null_safe.is_empty() && spec.inputs.len() != 2 {
            return Err(internal(format!(
                "a stream delta join of {} inputs has no key",
                spec.inputs.len()
            )));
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
        Ok(Self { spec, keys, fields })
    }

    /// Every input's arrangement, empty.
    pub(crate) fn arrangements(&self) -> Result<Vec<Arrangement>> {
        (0..self.spec.inputs.len())
            .map(|input| Arrangement::new(self.spec.operator.0, input, 0, &self.keys))
            .collect()
    }

    /// The names of the states of a join of `inputs` inputs on `keys`, in input order.
    ///
    /// # Errors
    /// An internal error when a key's type has no state key.
    pub fn state_names(
        operator: StateOperatorId,
        inputs: usize,
        keys: &[JoinKey],
    ) -> Result<Vec<String>> {
        (0..inputs)
            .map(|input| {
                let arrangement = Arrangement::new(operator.0, input, 0, keys)?;
                Ok(arrangement.state_name().to_owned())
            })
            .collect()
    }

    /// Every input's table, empty.
    fn tables(&self) -> Result<Vec<Table>> {
        let arrangements = self.arrangements()?;
        self.tables_of(arrangements.iter().map(Arrangement::state_name))
    }

    /// An empty table for each of `names`, which are states of the operator.
    ///
    /// # Errors
    /// An internal error when the layout lacks a name.
    pub(crate) fn tables_of<'a>(&self, names: impl Iterator<Item = &'a str>) -> Result<Vec<Table>> {
        names
            .map(|name| Table::new(self.spec.operator, &self.spec.layout, name))
            .collect()
    }

    pub(crate) async fn start(&self, ctx: &StreamTaskContext) -> Result<Task> {
        self.start_with(self.tables()?, ctx).await
    }

    /// A task whose tables are `tables`, one per input.
    pub(crate) async fn start_with(
        &self,
        tables: Vec<Table>,
        ctx: &StreamTaskContext,
    ) -> Result<Task> {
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
            handle,
            released: ctx.released.clone(),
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
    pub(crate) fn hold(
        &self,
        input: u32,
        batch: &Batch,
        task: &mut Task,
    ) -> Result<OperatorOutput> {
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
    pub(crate) fn changes(&self, input: usize, pending: &[Batch]) -> Result<Changes> {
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

    /// The held changes of every input, and the key groups they touch.
    pub(crate) fn epoch_changes(
        &self,
        task: &Task,
    ) -> Result<(Vec<Changes>, BTreeMap<u16, Touched>)> {
        let changes = task
            .pending
            .iter()
            .enumerate()
            .map(|(input, pending)| self.changes(input, pending))
            .collect::<Result<Vec<_>>>()?;
        let touched = self.touched(&changes, &task.groups)?;
        Ok((changes, touched))
    }

    /// Loads the stored rows of the touched keys into every input's arrangement; returns the bytes that are missing
    /// when the pool refuses them.
    pub(crate) async fn load(
        &self,
        task: &mut Task,
        touched: &Touched,
        arrangements: &mut [Arrangement],
    ) -> Result<Option<usize>> {
        let handle = task.handle.as_ref();
        for (arrangement, table) in arrangements.iter_mut().zip(&task.tables) {
            for key in &touched.keys {
                let missing = table
                    .load_entries(
                        handle,
                        key,
                        touched.group,
                        &mut task.memory,
                        |row, weight| {
                            arrangement.load_row(row, weight);
                        },
                    )
                    .await?;
                if missing.is_some() {
                    return Ok(missing);
                }
            }
        }
        Ok(None)
    }

    /// Every input's changes in one key group, as columns and prepared for its arrangement.
    pub(crate) fn deltas(
        &self,
        changes: &[Changes],
        touched: &Touched,
        arrangements: &[Arrangement],
    ) -> Result<(Vec<Changes>, Vec<PreparedDelta>)> {
        let mut parts = Vec::with_capacity(changes.len());
        let mut deltas = Vec::with_capacity(changes.len());
        for ((change, rows), arrangement) in changes.iter().zip(&touched.rows).zip(arrangements) {
            let part = change.take(rows)?;
            deltas.push(arrangement.prepare(
                &part.keys,
                &part.rows,
                &part.weights,
                self.spec.late,
            )?);
            parts.push(part);
        }
        Ok((parts, deltas))
    }

    /// Adds the inner join's change in key group `raw` to `joined`, and `deltas` to the arrangements; returns the
    /// bytes `joined` grew by. The caller has charged [`build_bytes`].
    pub(crate) fn join(
        &self,
        arrangements: &mut [Arrangement],
        deltas: &[PreparedDelta],
        raw: u16,
        joined: &mut Joined,
    ) -> Result<usize> {
        let order: Vec<usize> = (0..deltas.len()).collect();
        let rows = delta_join(
            &mut arrangements.iter_mut().collect::<Vec<_>>(),
            &deltas.iter().collect::<Vec<_>>(),
            &order,
        )?;
        if rows.is_empty() {
            return Ok(0);
        }
        let inputs: Vec<&Arrangement> = arrangements.iter().collect();
        let (columns, weights) = joined_columns(&rows, &inputs, &self.fields, raw)?;
        let batch = counted_batch(&self.spec.schema, columns, weights.len())?;
        Ok(joined.push(batch, &weights))
    }

    /// The join's change for the held batches, which it adds to the state; `None` when no row changed.
    async fn evaluate(&self, task: &mut Task) -> Result<Evaluated> {
        if let Some(missing) = task.charge_epoch() {
            return Ok(task.refused(missing));
        }
        // What stays charged from one key group to the next.
        let mut kept = task.memory.size();
        let (changes, groups) = self.epoch_changes(task)?;
        let mut joined = Joined::default();
        let mut written: Vec<Writes> = vec![Vec::new(); changes.len()];
        let mut late_dropped = 0;
        for (raw, touched) in groups {
            let mut arrangements = self.arrangements()?;
            if let Some(missing) = self.load(task, &touched, &mut arrangements).await? {
                return Ok(task.refused(missing));
            }
            let (_, deltas) = self.deltas(&changes, &touched, &arrangements)?;
            if self.keys.is_empty() {
                let missing = self
                    .pairs(
                        &mut task.memory,
                        &arrangements,
                        &deltas,
                        raw,
                        &mut joined,
                        &mut kept,
                    )
                    .await?;
                if let Some(missing) = missing {
                    return Ok(task.refused(missing));
                }
                for (arrangement, delta) in arrangements.iter_mut().zip(&deltas) {
                    arrangement.integrate(delta)?;
                }
            } else {
                let (rows, bytes) = joined_size(&arrangements, &deltas);
                let width = self.spec.schema.fields().len();
                if let Some(missing) = task.charge(build_bytes(rows, bytes, width)) {
                    return Ok(task.refused(missing));
                }
                kept += self.join(&mut arrangements, &deltas, raw, &mut joined)?;
            }
            for (((delta, arrangement), table), written) in deltas
                .iter()
                .zip(&arrangements)
                .zip(&task.tables)
                .zip(&mut written)
            {
                late_dropped += delta.late_retractions_dropped();
                let new = writes(delta, table.place, touched.group, |key| {
                    arrangement.weight(key)
                });
                kept += write_bytes(table.place, &new);
                written.extend(new);
            }
            if let Some(missing) = resize(&mut task.memory, kept) {
                return Ok(task.refused(missing));
            }
        }
        if let Some(missing) = task.charge(joined.output_bytes()) {
            return Ok(task.refused(missing));
        }
        // The output may fail on its residual condition, so the state is written after it.
        let output = if self.keys.is_empty() {
            self.rows(joined)?
        } else {
            self.output(joined)?
        };
        task.apply(written, late_dropped);
        Ok(Evaluated::Done(output))
    }

    /// The rows of `joined` that pass the residual condition.
    pub(crate) fn output(&self, joined: Joined) -> Result<Option<Batch>> {
        let Some((data, weights)) = self.whole(joined)? else {
            return Ok(None);
        };
        let (data, weights) = self.matching(data, weights)?;
        if data.num_rows() == 0 {
            return Ok(None);
        }
        Ok(Some(Batch::with_weights(data, Weights::Column(weights))?))
    }

    /// The rows of `joined`, which passed the residual condition already.
    pub(crate) fn rows(&self, joined: Joined) -> Result<Option<Batch>> {
        self.whole(joined)?
            .map(|(data, weights)| Batch::with_weights(data, Weights::Column(weights)))
            .transpose()
    }

    /// The batches of `joined` as one; `None` when it has none.
    fn whole(&self, joined: Joined) -> Result<Option<(RecordBatch, Int64Array)>> {
        if joined.batches.is_empty() {
            return Ok(None);
        }
        let data = arrow_select::concat::concat_batches(&self.spec.schema, &joined.batches)
            .map_err(|e| arrow_error(&e))?;
        Ok(Some((data, Int64Array::from(joined.weights))))
    }

    /// The rows of `data` that pass the residual condition, with their weights.
    fn matching(
        &self,
        data: RecordBatch,
        weights: Int64Array,
    ) -> Result<(RecordBatch, Int64Array)> {
        let Some(residual) = &self.spec.residual else {
            return Ok((data, weights));
        };
        // A NULL condition is no match, as in a WHERE; the filter drops both.
        let mask = residual.evaluate(&data)?;
        let data =
            arrow_select::filter::filter_record_batch(&data, &mask).map_err(|e| arrow_error(&e))?;
        let kept = arrow_select::filter::filter(&weights, &mask).map_err(|e| arrow_error(&e))?;
        Ok((data, Int64Array::from(kept.to_data())))
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut Task) -> Result<EmitStep> {
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream delta join in {:?}",
                frame.epoch.0, task.epoch
            )));
        }
        if task.has_pending() {
            match self.evaluate(task).await? {
                Evaluated::Done(Some(output)) => return Ok(EmitStep::Batch(output)),
                Evaluated::Done(None) => {}
                Evaluated::NeedMemory(bytes) => return Ok(EmitStep::NeedMemory { bytes }),
            }
        }
        if frame.kind == BarrierKind::EpochOnly {
            return Ok(EmitStep::Done(None));
        }
        Ok(EmitStep::Done(Some(task.commit(frame.epoch).await?)))
    }
}

/// A batch of `rows` rows. A join that only counts returns no columns, so the number is given.
pub(crate) fn counted_batch(
    schema: &SchemaRef,
    columns: Vec<ArrayRef>,
    rows: usize,
) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
        .map_err(|e| arrow_error(&e))
}

pub(crate) fn task_of(local: &mut LocalState) -> Result<&mut Task> {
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

    fn take_late(&self, local: &mut LocalState) -> Vec<LateRows> {
        task_of(local).map_or_else(
            |_| Vec::new(),
            |task| take_dropped(self.spec.operator, &mut task.late_dropped),
        )
    }
}
