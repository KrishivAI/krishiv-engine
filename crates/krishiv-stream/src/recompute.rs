// SPDX-License-Identifier: Apache-2.0
//! `GROUP BY` over a change stream whose aggregates cannot be inverted (0.4 M1 design §4): the groups an epoch
//! touches are evaluated again from their stored rows. A changed group emits its old row with weight `-1` and its new
//! one with `+1`; an unchanged one emits nothing.
//!
//! The state is that of [`RecomputeGroups`], per key group: `groups` (`norm(g)` ‖ `RowValue(g, args)` → weight) and
//! `out` (`norm(g)` → the last emitted output row).
//!
//! One group is folded at a time, `CHUNK_ROWS` rows a step, by an aggregate over the argument columns alone. A row
//! with a larger weight is folded once and its state doubled, so its cost follows the bits of its weight. The
//! grouping columns come from the group's representative row, so keys that are equal but not identical (collated
//! strings) stay one group.
//!
//! `DISTINCT` calls, which must share one set of arguments, are evaluated in a pass of their own over the same stored
//! rows: each set of argument values is folded once, whatever its weight. The state does not differ for them.
//!
//! The input Δ of an epoch is held until the barrier and evaluated as one, so a retraction that arrives before its
//! insertion in the same epoch is not late. The held batches are charged to the task's reservation and do not
//! spill. Only the keys the Δ touches are read. Writes stay in the [`Overlay`] until a checkpoint barrier commits
//! them.
//!
//! [`lower`] makes the operator's [`StreamRecomputeSpec`] from its plan node.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, UInt32Array, new_empty_array,
};
use arrow_schema::{Schema, SchemaRef};
use arrow_select::take::take;
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_exec::aggregate::keyed_state::{KeyedAggregate, Reserve};
use krishiv_exec::aggregate::{AggregateSpec, distinct_arguments};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::ivm::recompute::{Group, OutputRow, RecomputeGroups};
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::rows::norm_key::{NormKeyEncoder, normalize_floats};
use krishiv_exec::rows::row_value::{RowValueError, decode_rows, encode_row};
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_kernels::hash::routing::EMPTY_KEY_GROUP;
use krishiv_memory::Reservation;
use krishiv_state::key::encode_key;
use krishiv_state::{KeyGroup, KeyRef, StateBackend, StateHandle, StateOperatorId};
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::EpochId;

use crate::context::StreamTaskContext;
use crate::ivm_state::{
    Evaluated, LAST_COMMIT, Table, arrow_error, concat, epoch_scratch, final_schema, internal,
    own_group, refused, state_corrupt, take_dropped, value_of, weight_value,
};
use crate::join::overlay::Overlay;
use crate::late_rows::LateRows;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, open_state};

pub mod lower;
#[cfg(test)]
mod tests;

/// Rows decoded and folded at a time, and the most copies of a row that are folded one by one.
const CHUNK_ROWS: usize = 8192;

/// What an output row takes in a column besides its bytes, and what a loaded or changed one takes besides its row.
const COLUMN_BYTES: usize = 16;
const ROW_BYTES: usize = 128;

/// What an encoded argument set takes besides its bytes.
const SEEN_BYTES: usize = 64;

/// A recomputed aggregate over a change stream: its input and its state.
#[derive(Debug, Clone)]
pub struct StreamRecomputeSpec {
    /// The operator's id in the query.
    pub operator: StateOperatorId,
    /// The aggregate over the input: final output, no spill.
    pub aggregate: AggregateSpec,
    /// Whether each call of `aggregate` is over its `DISTINCT` arguments.
    pub distinct: Vec<bool>,
    /// The types of `aggregate.group_by`.
    pub key_types: Vec<DataType>,
    /// `krishiv.ivm.lateRetraction`.
    pub late: LateRetraction,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The slots of the operator's states.
    pub layout: OperatorLayout,
    /// The snapshots to start from; empty for a new query.
    pub restore: Option<RestoreFrom>,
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
    /// The calls over every row, then those over the distinct arguments; a part without calls is left out.
    parts: Vec<Part>,
}

/// Calls that fold the same rows of a group.
#[derive(Debug)]
struct Part {
    /// The calls over `arg_schema`, without grouping columns.
    evaluator: KeyedAggregate,
    /// Which calls of the aggregate they are.
    calls: Vec<usize>,
    /// Set for the `DISTINCT` calls.
    distinct: Option<DistinctArguments>,
}

/// The arguments the `DISTINCT` calls share: their columns in `arg_schema`, and what compares them.
#[derive(Debug)]
struct DistinctArguments {
    columns: Vec<usize>,
    encoder: NormKeyEncoder,
}

/// The argument sets of one group that were folded.
#[derive(Default)]
struct Seen {
    keys: BTreeSet<Vec<u8>>,
    bytes: usize,
}

/// One task's state.
struct RecomputeTask {
    handle: Box<dyn StateHandle>,
    released: ReleasedThrough,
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
    /// Loads the stored rows and output rows of `keys`, the waiting writes over the committed ones; returns the bytes
    /// that are missing when the pool refuses them.
    async fn load(
        &mut self,
        keys: &BTreeMap<Vec<u8>, KeyGroup>,
        state: &mut RecomputeGroups,
    ) -> Result<Option<usize>> {
        let handle = self.handle.as_ref();
        for (norm_key, &group) in keys {
            let missing = self
                .rows
                .load_entries(
                    handle,
                    norm_key,
                    group,
                    &mut self.memory,
                    |state_key, weight| {
                        state.load_row(state_key, weight);
                    },
                )
                .await?;
            if missing.is_some() {
                return Ok(missing);
            }
        }
        // The keys that are looked up, and those of the loaded rows.
        let bytes = keys.keys().map(|key| 2 * key.len() + ROW_BYTES).sum();
        if self.memory.try_grow(bytes).is_err() {
            return Ok(Some(bytes));
        }
        let mut wanted = Vec::new();
        for (norm_key, &group) in keys {
            let key = encode_key(group, self.out.place.slot, norm_key);
            match self.out.overlay.get(&key) {
                Some(Some(value)) => {
                    // The row, its copy to compare with, and the one in the output when it is retracted.
                    let bytes = 3 * value.len();
                    if self.memory.try_grow(bytes).is_err() {
                        return Ok(Some(bytes));
                    }
                    let row = self.out.body(&key, value)?;
                    state.load_out(norm_key.clone(), row.to_vec());
                }
                Some(None) => {}
                None => wanted.push((norm_key, key)),
            }
        }
        if wanted.is_empty() {
            return Ok(None);
        }
        let refs: Vec<KeyRef<'_>> = wanted.iter().map(|(_, key)| KeyRef(key)).collect();
        let found = self.handle.multi_get(&refs, LAST_COMMIT).await?;
        if found.len() != wanted.len() {
            return Err(internal(format!(
                "{} state values for {} keys",
                found.len(),
                wanted.len()
            )));
        }
        // The rows as they were read, and the same three copies.
        let bytes = found.iter().flatten().map(|value| 4 * value.len()).sum();
        if self.memory.try_grow(bytes).is_err() {
            return Ok(Some(bytes));
        }
        for ((norm_key, key), value) in wanted.iter().zip(&found) {
            if let Some(value) = value {
                let row = self.out.body(key, value)?;
                state.load_out((*norm_key).clone(), row.to_vec());
            }
        }
        Ok(None)
    }

    /// The bytes of the held batches and of the writes since the last checkpoint.
    fn held_bytes(&self) -> usize {
        self.pending_bytes + self.rows.overlay.held_bytes() + self.out.overlay.held_bytes()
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

fn encode(columns: &[ArrayRef], row: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    encode_row(columns, row, &mut bytes).map_err(|e| internal(e.to_string()))?;
    Ok(bytes)
}

impl DistinctArguments {
    /// Puts the rows of `entries` whose arguments the group did not have yet into `taken`, and returns `args` as the
    /// calls see them (`-0.0` is `0.0`, every NaN the same one); `None` when `reserve` refused.
    fn unseen(
        &self,
        args: &[ArrayRef],
        entries: &[(&[u8], i64)],
        seen: &mut Seen,
        taken: &mut Vec<u32>,
        reserve: Reserve<'_>,
    ) -> Result<Option<Vec<ArrayRef>>> {
        let mut args = args.to_vec();
        let mut compared = Vec::with_capacity(self.columns.len());
        for &column in &self.columns {
            let arg = args
                .get_mut(column)
                .ok_or_else(|| internal("a DISTINCT argument is missing"))?;
            *arg = normalize_floats(arg)?;
            compared.push(Arc::clone(arg));
        }
        let keys = self.encoder.encode(&compared, entries.len())?;
        let bytes: usize = keys.iter().map(|key| key.len() + SEEN_BYTES).sum();
        if !reserve(seen.bytes.saturating_add(bytes)) {
            return Ok(None);
        }
        for ((row, key), &(_, weight)) in (0u32..).zip(keys).zip(entries) {
            if weight < 0 {
                return Err(internal("a stored row with a negative weight"));
            }
            let bytes = key.len() + SEEN_BYTES;
            if weight > 0 && seen.keys.insert(key) {
                seen.bytes += bytes;
                taken.push(row);
            }
        }
        Ok(Some(args))
    }
}

impl StreamRecomputeGroups {
    /// The operator of `spec`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a column the input does not have, or a grouping or `DISTINCT` argument type that is never
    /// a key; the errors of [`KeyedAggregate::new`] and [`distinct_arguments`].
    pub fn new(spec: StreamRecomputeSpec) -> Result<Self> {
        if spec.key_types.len() != spec.aggregate.group_by.len() {
            return Err(internal(format!(
                "a stream recompute has {} grouping columns and {} types for them",
                spec.aggregate.group_by.len(),
                spec.key_types.len()
            )));
        }
        // Fails here, not in the first epoch, for types that cannot be keys.
        let [rows, out] = Self::state_names(spec.operator, &spec.key_types)?;
        spec.layout.place(&rows)?;
        spec.layout.place(&out)?;
        let schema = final_schema(&spec.aggregate)?;
        distinct_arguments(&spec.aggregate.aggregates, &spec.distinct)?;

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
        let parts = Self::parts(&inner, &spec.distinct)?;
        Ok(Self {
            schema,
            stored: Arc::new(Schema::new(stored)),
            args,
            arg_schema,
            parts,
            spec,
        })
    }

    /// The parts of `inner`, an aggregate over the argument columns.
    fn parts(inner: &AggregateSpec, distinct: &[bool]) -> Result<Vec<Part>> {
        let arguments = distinct_arguments(&inner.aggregates, distinct)?;
        let part = |of_distinct: bool| {
            let (calls, aggregates) = inner
                .aggregates
                .iter()
                .zip(distinct)
                .enumerate()
                .filter(|(_, (_, distinct))| **distinct == of_distinct)
                .map(|(at, (call, _))| (at, call.clone()))
                .unzip();
            let spec = AggregateSpec {
                aggregates,
                ..inner.clone()
            };
            Ok::<_, krishiv_common::error::KrishivError>(Part {
                evaluator: KeyedAggregate::new(spec)?,
                calls,
                distinct: None,
            })
        };
        let mut parts = Vec::new();
        if arguments.is_none() || distinct.contains(&false) {
            parts.push(part(false)?);
        }
        if let Some(columns) = arguments {
            let types = columns
                .iter()
                .map(|&column| {
                    let field = inner.input.fields().get(column);
                    DataType::from_arrow_field(
                        field.ok_or_else(|| internal("a DISTINCT argument is missing"))?,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            parts.push(Part {
                distinct: Some(DistinctArguments {
                    columns: columns.to_vec(),
                    encoder: NormKeyEncoder::new(&types)?,
                }),
                ..part(true)?
            });
        }
        Ok(parts)
    }

    /// The names of the states of a recompute grouped by keys of `key_types`: the stored rows, then the output rows.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a key's type has no state key.
    pub fn state_names(operator: StateOperatorId, key_types: &[DataType]) -> Result<[String; 2]> {
        let names = RecomputeGroups::new(operator.0, key_types)?;
        Ok([names.groups_state_name(), names.out_state_name()].map(str::to_owned))
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<RecomputeTask> {
        let spec = &self.spec;
        let backend = spec.backend.as_ref();
        let [rows, out] = Self::state_names(spec.operator, &spec.key_types)?;
        let handle = open_state(
            backend,
            ctx,
            spec.operator,
            &spec.layout,
            spec.restore.as_ref(),
        )
        .await?;
        Ok(RecomputeTask {
            handle,
            released: ctx.released.clone(),
            groups: ctx.key_groups.clone(),
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            rows: Table::new(spec.operator, &spec.layout, &rows)?,
            out: Table::new(spec.operator, &spec.layout, &out)?,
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
    async fn evaluate(&self, task: &mut RecomputeTask, touch_global: bool) -> Result<Evaluated> {
        let num_rows = task.pending.iter().map(Batch::num_rows).sum();
        let scratch = epoch_scratch(task.pending_bytes, num_rows);
        if task.memory.try_grow(scratch).is_err() {
            return Ok(task.refused(scratch));
        }
        let (group, args, weights) = self.delta(&task.pending)?;
        let mut state = RecomputeGroups::new(self.spec.operator.0, &self.spec.key_types)?;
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
        if let Some(missing) = task.load(&keys, &mut state).await? {
            return Ok(task.refused(missing));
        }
        let stored: BTreeMap<Vec<u8>, Vec<u8>> = state
            .out()
            .map(|(key, row)| (key.to_vec(), row.to_vec()))
            .collect();
        let delta = state.prepare(&group, &args, &weights, self.spec.late)?;
        let mut missing = None;
        let applied = state.apply(&delta, touch_global, |group| {
            match self.evaluate_group(group, &mut task.memory)? {
                Ok(row) => Ok(row),
                Err(bytes) => {
                    missing = Some(bytes);
                    Err(internal("the pool refused a group's evaluation"))
                }
            }
        });
        // `state` is of this evaluation alone, so a refusal has changed nothing.
        if let Some(missing) = missing {
            return Ok(task.refused(missing));
        }
        let output = applied?;

        // What changed: the weight of every row of the Δ and the output row of every key whose
        // row changed.
        let mut rows = Vec::new();
        for (norm_key, row, _) in delta.rows() {
            let group = keys
                .get(norm_key)
                .ok_or_else(|| internal("a recompute Δ row of a key that was not loaded"))?;
            let state_key = [norm_key, row].concat();
            let key = encode_key(*group, task.rows.place.slot, &state_key);
            rows.push((key, state.weight(&state_key)));
        }
        let out: Vec<(Bytes, Option<Bytes>)> = keys
            .iter()
            .filter(|(norm_key, _)| {
                stored.get(*norm_key).map(Vec::as_slice) != state.out_row(norm_key)
            })
            .map(|(norm_key, &group)| {
                let value = state
                    .out_row(norm_key)
                    .map(|row| value_of(task.out.place, row));
                (encode_key(group, task.out.place.slot, norm_key), value)
            })
            .collect();

        let bytes: usize = rows
            .iter()
            .map(|(key, weight)| Overlay::entry_bytes(key, &weight_value(task.rows.place, *weight)))
            .chain(out.iter().map(|(key, value)| {
                Overlay::entry_bytes(key, value.as_ref().unwrap_or(&Bytes::new()))
            }))
            .sum();
        let built: usize = output
            .iter()
            .map(|row| row.row.len() + self.schema.fields().len() * COLUMN_BYTES + ROW_BYTES)
            .sum();
        if task.memory.try_grow(bytes + built).is_err() {
            return Ok(task.refused(bytes + built));
        }
        let output = self.output(&output)?;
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

        Ok(Evaluated::Done(output))
    }

    fn output(&self, rows: &[OutputRow]) -> Result<Option<Batch>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let values: Vec<&[u8]> = rows.iter().map(|row| row.row.as_slice()).collect();
        let columns = decode_rows(self.schema.fields(), &values)
            .map_err(|e| self.unreadable(RecomputeGroups::out_state_name, &e))?;
        let data = RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(|e| {
            internal(format!(
                "a stream recompute could not build its output: {e}"
            ))
        })?;
        let weights = Int64Array::from_iter_values(rows.iter().map(|row| row.weight));
        Ok(Some(Batch::with_weights(data, Weights::Column(weights))?))
    }

    /// The output row of `group`, as a `RowValue`, or the bytes that are missing when the pool refuses them. The row
    /// stays charged.
    fn evaluate_group(
        &self,
        group: &Group<'_>,
        memory: &mut Reservation,
    ) -> Result<std::result::Result<Vec<u8>, usize>> {
        let base = memory.size();
        let mut missing = None;
        let result = self.evaluate_rows(group, &mut |bytes| {
            let grow = base.saturating_add(bytes).saturating_sub(memory.size());
            let granted = grow == 0 || memory.try_grow(grow).is_ok();
            if !granted {
                missing = Some(grow);
            }
            granted
        });
        let Some(row) = result? else {
            let missing = missing
                .ok_or_else(|| internal("an aggregate stopped without a refused request"))?;
            return Ok(Err(missing));
        };
        memory.shrink(memory.size().saturating_sub(base));
        // The row in the state, in the output and in the overlay.
        let bytes = 3 * row.len() + ROW_BYTES;
        if memory.try_grow(bytes).is_err() {
            return Ok(Err(bytes));
        }
        Ok(Ok(row))
    }

    /// [`Self::evaluate_group`] under `reserve`; `None` when it refused.
    fn evaluate_rows(&self, group: &Group<'_>, reserve: Reserve<'_>) -> Result<Option<Vec<u8>>> {
        let mut values: Vec<Option<ArrayRef>> = vec![None; self.spec.distinct.len()];
        let mut held = 0;
        for part in &self.parts {
            let mut reserve = |bytes: usize| reserve(bytes.saturating_add(held));
            let Some(row) = self.evaluate_part(part, group, &mut reserve)? else {
                return Ok(None);
            };
            held += row.get_array_memory_size();
            for (&call, value) in part.calls.iter().zip(row.columns()) {
                if let Some(slot) = values.get_mut(call) {
                    *slot = Some(Arc::clone(value));
                }
            }
        }
        let mut columns = self.representative(group)?;
        for value in values {
            columns.push(value.ok_or_else(|| internal("an aggregate call was not evaluated"))?);
        }
        encode(&columns, 0).map(Some)
    }

    /// The values of `part`'s calls over `group`, one row; `None` when `reserve` refused.
    fn evaluate_part(
        &self,
        part: &Part,
        group: &Group<'_>,
        reserve: Reserve<'_>,
    ) -> Result<Option<RecordBatch>> {
        let evaluator = &part.evaluator;
        let mut seen = Seen::default();
        let mut state = None;
        let mut taken: Vec<u32> = Vec::new();
        for entries in group.rows.chunks(CHUNK_ROWS) {
            let columns = self.decode(entries)?;
            let args = columns.get(self.spec.key_types.len()..).unwrap_or_default();
            let decoded: usize = columns.iter().map(|c| c.get_array_memory_size()).sum();
            let mut reserve = |bytes: usize| reserve(bytes.saturating_add(decoded));
            if let Some(distinct) = &part.distinct {
                let Some(args) =
                    distinct.unseen(args, entries, &mut seen, &mut taken, &mut reserve)?
                else {
                    return Ok(None);
                };
                let held = seen.bytes;
                let mut reserve = |bytes: usize| reserve(bytes.saturating_add(held));
                if !taken.is_empty()
                    && !self.fold(evaluator, &args, &mut taken, &mut state, &mut reserve)?
                {
                    return Ok(None);
                }
                continue;
            }
            for (row, &(_, weight)) in (0u32..).zip(entries) {
                let mut left = usize::try_from(weight)
                    .map_err(|_| internal("a stored row with a negative weight"))?;
                if left > CHUNK_ROWS {
                    // The rows before it first: the fold follows the order of the state keys.
                    if (!taken.is_empty()
                        && !self.fold(evaluator, args, &mut taken, &mut state, &mut reserve)?)
                        || !self.fold_copies(
                            evaluator,
                            args,
                            row,
                            left,
                            &mut state,
                            &mut reserve,
                        )?
                    {
                        return Ok(None);
                    }
                    continue;
                }
                while left > 0 {
                    let copies = left.min(CHUNK_ROWS - taken.len());
                    taken.extend(std::iter::repeat_n(row, copies));
                    left -= copies;
                    if taken.len() == CHUNK_ROWS
                        && !self.fold(evaluator, args, &mut taken, &mut state, &mut reserve)?
                    {
                        return Ok(None);
                    }
                }
            }
            if !taken.is_empty()
                && !self.fold(evaluator, args, &mut taken, &mut state, &mut reserve)?
            {
                return Ok(None);
            }
        }
        let state = match state {
            Some(state) => state,
            // An aggregate without grouping columns, of no rows.
            None => {
                let empty = Batch::new(RecordBatch::new_empty(Arc::clone(&self.arg_schema)));
                match evaluator.partial(&empty, &mut *reserve)? {
                    Some(state) => state,
                    None => return Ok(None),
                }
            }
        };
        let held = state.get_array_memory_size();
        let mut reserve = |bytes: usize| reserve(bytes.saturating_add(held));
        evaluator.finish(&state, &mut reserve)
    }

    /// Folds the rows `taken` of `args` onto `state` and empties `taken`; `false` when `reserve` refused.
    fn fold(
        &self,
        evaluator: &KeyedAggregate,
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
        let Some(new) = evaluator.partial(&Batch::new(batch), &mut reserve)? else {
            return Ok(false);
        };
        *state = match old {
            None => Some(new),
            Some(old) => evaluator.merge(&old, &new, &mut reserve)?,
        };
        Ok(state.is_some())
    }

    /// Folds `copies` copies of `row` onto `state`: the state of one copy is merged with itself, so there are two merges
    /// at most per bit of `copies`; `false` when `reserve` refused.
    fn fold_copies(
        &self,
        evaluator: &KeyedAggregate,
        args: &[ArrayRef],
        row: u32,
        copies: usize,
        state: &mut Option<RecordBatch>,
        reserve: Reserve<'_>,
    ) -> Result<bool> {
        let held = state.as_ref().map_or(0, RecordBatch::get_array_memory_size);
        let mut reserve = |bytes: usize| reserve(bytes.saturating_add(held));
        let mut power = None;
        if !self.fold(evaluator, args, &mut vec![row], &mut power, &mut reserve)? {
            return Ok(false);
        }
        let mut left = copies;
        while let Some(double) = power.take() {
            let size = double.get_array_memory_size();
            let mut reserve = |bytes: usize| reserve(bytes.saturating_add(size));
            if left & 1 == 1 {
                let sum = match state.take() {
                    None => Some(double.clone()),
                    Some(old) => evaluator.merge(&old, &double, &mut reserve)?,
                };
                if sum.is_none() {
                    return Ok(false);
                }
                *state = sum;
            }
            left >>= 1;
            if left == 0 {
                break;
            }
            let summed = state.as_ref().map_or(0, RecordBatch::get_array_memory_size);
            let mut reserve = |bytes: usize| reserve(bytes.saturating_add(summed));
            power = evaluator.merge(&double, &double, &mut reserve)?;
            if power.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The error of a row of the state `name` that does not decode.
    fn unreadable(
        &self,
        name: fn(&RecomputeGroups) -> &str,
        error: &RowValueError,
    ) -> krishiv_common::error::KrishivError {
        match RecomputeGroups::new(self.spec.operator.0, &self.spec.key_types) {
            Ok(names) => state_corrupt(self.spec.operator, name(&names), &[], error),
            Err(e) => e,
        }
    }

    /// The columns of stored rows: grouping columns, then arguments.
    fn decode(&self, entries: &[(&[u8], i64)]) -> Result<Vec<ArrayRef>> {
        let values: Vec<&[u8]> = entries.iter().map(|(row, _)| *row).collect();
        decode_rows(self.stored.fields(), &values)
            .map_err(|e| self.unreadable(RecomputeGroups::groups_state_name, &e))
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
            .map_err(|e| self.unreadable(RecomputeGroups::out_state_name, &e))?;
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
        if !task.pending.is_empty() || touch_global {
            match self.evaluate(task, touch_global).await? {
                Evaluated::Done(Some(output)) => return Ok(EmitStep::Batch(output)),
                Evaluated::Done(None) => {}
                Evaluated::NeedMemory(bytes) => return Ok(EmitStep::NeedMemory { bytes }),
            }
        }
        if frame.kind == BarrierKind::EpochOnly {
            return Ok(EmitStep::Done(None));
        }
        let handle = task.handle.as_mut();
        task.rows.stage(handle);
        task.out.stage(handle);
        let snapshot = task.released.commit(handle, frame.epoch).await?;
        task.settle_memory();
        Ok(EmitStep::Done(Some(vec![snapshot])))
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

    fn take_late(&self, local: &mut LocalState) -> Vec<LateRows> {
        task_of(local).map_or_else(
            |_| Vec::new(),
            |task| take_dropped(self.spec.operator, &mut task.late_dropped),
        )
    }
}
