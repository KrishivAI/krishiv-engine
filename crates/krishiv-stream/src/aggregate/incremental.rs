// SPDX-License-Identifier: Apache-2.0
//! `GROUP BY` over a change stream whose aggregates can be inverted (0.4 M1 design §2): `count`, and `sum`/`avg`
//! over exact types. A group keeps running totals, so a deletion is subtracted and no input row is stored. A changed
//! group emits its old row with weight `-1` and its new one with `+1`; an unchanged one emits nothing.
//!
//! The state, per key group: `agg` (`norm(g)` → [`GroupState`]) and, for collated grouping columns only, `agg_keys`
//! (`norm(g)` ‖ `RowValue(g)` → weight), which says how many rows still carry each spelling of a key.
//!
//! The grouping columns of the output are the group's representative, stored in its [`GroupState`]. It changes only
//! when the last row that spells the key that way leaves.
//!
//! The input Δ of an epoch is held until the barrier and folded as one, so a retraction that arrives before its
//! insertion in the same epoch is not late. The held batches are charged to the task's reservation and do not
//! spill. Only the keys the Δ touches are read. Writes stay in the [`Overlay`] until a checkpoint barrier commits
//! them.
//!
//! [`lower`] makes the operator's [`StreamIncAggregateSpec`] from its plan node.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, new_empty_array};
use arrow_schema::{Fields, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, KrishivIvmWeightOverflow};
use krishiv_exec::aggregate::AggregateSpec;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::ivm::agg_state::{AggStateError, GroupState, IvmAggSpec, emit_array};
use krishiv_exec::ivm::variants::{KeyVariants, VariantsState};
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::rows::norm_key::{NormKeyEncoder, check_state_key_len, normalize_floats};
use krishiv_exec::rows::row_value::{decode_rows, encode_row};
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
    Evaluated, LAST_COMMIT, Table, arrow_error, concat, corrupt, epoch_scratch, final_schema,
    internal, own_group, refused, weight_value,
};
use crate::join::overlay::Overlay;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, StatePlace, open_state};

pub mod lower;
#[cfg(test)]
mod tests;

/// Bytes a loaded group is charged beside its key and representative: the map entries, then each call's totals.
const GROUP_BYTES: usize = 128;
const CALL_BYTES: usize = 64;

/// An incremental aggregate over a change stream: its input and its state.
#[derive(Debug, Clone)]
pub struct StreamIncAggregateSpec {
    /// The operator's id in the query.
    pub operator: StateOperatorId,
    /// The aggregate over the input: final output, no spill.
    pub aggregate: AggregateSpec,
    /// The types of `aggregate.group_by`.
    pub key_types: Vec<DataType>,
    /// `krishiv.ivm.lateRetraction`. A total has no row to drop, so `warn_drop` acts as `full_refresh` here.
    pub late: LateRetraction,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The slots of the operator's states.
    pub layout: OperatorLayout,
    /// The snapshots to start from; empty for a new query.
    pub restore: Option<RestoreFrom>,
}

/// The streaming incremental aggregate.
#[derive(Debug)]
pub struct StreamIncAggregate {
    spec: StreamIncAggregateSpec,
    /// The output: the grouping columns, then the values.
    schema: SchemaRef,
    key_fields: Fields,
    calls: Vec<IvmAggSpec>,
    encoder: NormKeyEncoder,
    agg: StatePlace,
    /// The state of the key spellings, for collated grouping columns.
    agg_keys: Option<StatePlace>,
}

/// One task's state.
struct IncAggregateTask {
    handle: Box<dyn StateHandle>,
    released: ReleasedThrough,
    groups: Range<u32>,
    memory: Reservation,
    epoch: Option<EpochId>,
    agg: Table,
    /// `agg_keys`, for collated grouping columns.
    keys: Option<Table>,
    /// The epoch's input Δ.
    pending: Vec<Batch>,
    pending_bytes: usize,
    /// Touched groups whose total left the range of its result type, counted once an epoch.
    range_guard_groups: u64,
    /// The global group's row was looked at once.
    seeded: bool,
}

/// The change of one row, per call: `None` for a row the call skips.
type Values = Vec<Option<i128>>;

/// A group the epoch touches.
#[derive(Default)]
struct Touched {
    /// The group's key as routed; [`KeyGroup`] does not give it back.
    raw_group: u16,
    /// The group's net change: weight per distinct argument values. Wide, since the changes of one epoch may leave
    /// 64 bits on the way to a net change that fits.
    changes: BTreeMap<Values, i128>,
    /// A row of the Δ with this key.
    row: Option<usize>,
}

/// The output rows and state writes of an epoch.
#[derive(Default)]
struct Folded {
    /// Per output row: the representative, the values and the weight.
    rows: Vec<(Vec<u8>, Values, i64)>,
    /// Per changed group: its state key and its new state, `None` to delete it.
    writes: Vec<(Bytes, Option<Bytes>)>,
    range_guard_groups: u64,
}

fn task_of(local: &mut LocalState) -> Result<&mut IncAggregateTask> {
    local
        .downcast_mut::<IncAggregateTask>()
        .ok_or_else(|| internal("an incremental aggregate was given another operator's state"))
}

fn encode(columns: &[ArrayRef], row: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    encode_row(columns, row, &mut bytes).map_err(|e| internal(e.to_string()))?;
    Ok(bytes)
}

impl IncAggregateTask {
    /// The bytes of the held batches and of the writes since the last checkpoint.
    fn held_bytes(&self) -> usize {
        self.pending_bytes
            + self.agg.overlay.held_bytes()
            + self.keys.as_ref().map_or(0, |t| t.overlay.held_bytes())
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

impl StreamIncAggregate {
    /// The operator of `spec`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a column the input does not have or a grouping type that is never a key;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for an aggregate that has no inverse; the errors of
    /// [`AggregateSpec::output_schema`].
    pub fn new(spec: StreamIncAggregateSpec) -> Result<Self> {
        let aggregate = &spec.aggregate;
        if spec.key_types.len() != aggregate.group_by.len() {
            return Err(internal(format!(
                "an incremental aggregate has {} grouping columns and {} types for them",
                aggregate.group_by.len(),
                spec.key_types.len()
            )));
        }
        let read = aggregate.aggregates.iter();
        let read = read.flat_map(|call| call.args.iter().chain(call.mask.as_ref()));
        for column in aggregate.group_by.iter().chain(read) {
            if *column >= aggregate.input.fields().len() {
                return Err(internal(format!(
                    "an incremental aggregate reads column {column}, which its input does not have"
                )));
            }
        }
        let encoder = NormKeyEncoder::new(&spec.key_types)?;
        let calls = aggregate
            .aggregates
            .iter()
            .map(|call| IvmAggSpec::new(call, aggregate.ansi))
            .collect::<Result<Vec<_>>>()?;
        let schema = final_schema(aggregate)?;
        let key_fields = schema
            .fields()
            .iter()
            .take(spec.key_types.len())
            .cloned()
            .collect();
        let mut places = Self::state_names(spec.operator, &spec.key_types)?
            .iter()
            .map(|name| spec.layout.place(name))
            .collect::<Result<Vec<_>>>()?
            .into_iter();
        let agg =
            (places.next()).ok_or_else(|| internal("an incremental aggregate has no state"))?;
        let agg_keys = places.next();
        Ok(Self {
            spec,
            schema,
            key_fields,
            calls,
            encoder,
            agg,
            agg_keys,
        })
    }

    /// Per epoch, the touched groups whose total was outside the range of its result type, summed over the task's
    /// life: such a group reads NULL or fails the refresh until rows leave it.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for another operator's state.
    pub fn range_guard_groups(&self, local: &mut LocalState) -> Result<u64> {
        Ok(task_of(local)?.range_guard_groups)
    }

    /// The names of the states of an aggregate grouped by keys of `key_types`: the groups, then the key spellings
    /// of collated keys.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a key's type has no state key.
    pub fn state_names(operator: StateOperatorId, key_types: &[DataType]) -> Result<Vec<String>> {
        let encoder = NormKeyEncoder::new(key_types)?;
        let mut names = vec![encoder.state_name("agg")];
        if encoder.collated() {
            let variants = KeyVariants::new(operator.0, key_types, VariantsState::AggKeys)?;
            names.push(variants.state_name().to_owned());
        }
        Ok(names)
    }

    fn agg_name(&self) -> String {
        self.encoder.state_name("agg")
    }

    fn variants(&self) -> Result<KeyVariants> {
        KeyVariants::new(
            self.spec.operator.0,
            &self.spec.key_types,
            VariantsState::AggKeys,
        )
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<IncAggregateTask> {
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
        Ok(IncAggregateTask {
            groups: ctx.key_groups.clone(),
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            handle,
            released: ctx.released.clone(),
            agg: Table::new(self.agg),
            keys: self.agg_keys.map(Table::new),
            pending: Vec::new(),
            pending_bytes: 0,
            range_guard_groups: 0,
            seeded: false,
        })
    }

    /// Keeps `batch` for the barrier.
    fn hold(&self, batch: &Batch, task: &mut IncAggregateTask) -> Result<OperatorOutput> {
        if task.epoch.is_none() {
            return Err(internal(
                "an incremental aggregate got a batch before its first epoch",
            ));
        }
        let data = batch.data();
        if data.num_columns() != self.spec.aggregate.input.fields().len() {
            return Err(internal(format!(
                "an incremental aggregate got {} columns for {}",
                data.num_columns(),
                self.spec.aggregate.input.fields().len()
            )));
        }
        if data.num_rows() == 0 {
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        let bytes = data.get_array_memory_size() + data.num_rows() * size_of::<i64>();
        if task.memory.try_grow(bytes).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        task.pending_bytes += bytes;
        task.pending.push(batch.clone());
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    /// The groups the Δ touches, each with its net change.
    fn touched(
        &self,
        columns: &[ArrayRef],
        weights: &[i64],
        group_by: &[ArrayRef],
    ) -> Result<BTreeMap<Vec<u8>, Touched>> {
        let norm_keys = self.encoder.encode(group_by, weights.len())?;
        let raw_groups = self.encoder.key_groups(group_by, weights.len())?;
        let column = |index: usize| {
            columns
                .get(index)
                .ok_or_else(|| internal(format!("the change has no column {index}")))
        };
        let mut calls: Vec<(Option<&BooleanArray>, Vec<&ArrayRef>)> = Vec::new();
        for call in &self.spec.aggregate.aggregates {
            let mask =
                match call.mask {
                    None => None,
                    Some(mask) => Some(column(mask)?.as_boolean_opt().ok_or_else(|| {
                        internal("an aggregate's filter is not a boolean column")
                    })?),
                };
            let args = call.args.iter().map(|&arg| column(arg));
            calls.push((mask, args.collect::<Result<_>>()?));
        }
        let mut touched: BTreeMap<Vec<u8>, Touched> = BTreeMap::new();
        let rows = norm_keys.into_iter().zip(raw_groups).zip(weights);
        for (row, ((norm_key, raw_group), &weight)) in rows.enumerate() {
            if weight == 0 {
                continue;
            }
            let values = calls
                .iter()
                .zip(&self.calls)
                .map(|((mask, args), call)| {
                    if mask.is_some_and(|m| !(m.is_valid(row) && m.value(row))) {
                        return Ok(None);
                    }
                    // `count(*)` has no argument; `count(a, b)` counts the rows where none is NULL.
                    let mut value = Some(0);
                    for arg in args {
                        value = call.value_at(arg, row)?;
                        if value.is_none() {
                            break;
                        }
                    }
                    Ok(value)
                })
                .collect::<Result<Values>>()?;
            let group = touched.entry(norm_key).or_insert_with(|| Touched {
                raw_group,
                changes: BTreeMap::new(),
                row: Some(row),
            });
            let held = group.changes.entry(values).or_insert(0);
            *held = held
                .checked_add(weight.into())
                .ok_or_else(|| self.weight_overflow())?;
        }
        Ok(touched)
    }

    /// The stored states of `keys`, the waiting writes over the committed ones; `None` for a new group.
    async fn load(
        &self,
        task: &mut IncAggregateTask,
        keys: &[Bytes],
        raw_groups: &[u16],
    ) -> Result<Vec<Option<GroupState>>> {
        let mut states: Vec<Option<GroupState>> = Vec::with_capacity(keys.len());
        let mut wanted = Vec::new();
        for (at, (key, &raw_group)) in keys.iter().zip(raw_groups).enumerate() {
            let state = match task.agg.overlay.get(key) {
                Some(Some(value)) => Some(self.decode(value, raw_group)?),
                Some(None) => None,
                None => {
                    wanted.push(at);
                    None
                }
            };
            states.push(state);
        }
        let refs: Vec<KeyRef<'_>> = wanted
            .iter()
            .filter_map(|&at| keys.get(at))
            .map(|key| KeyRef(key))
            .collect();
        if refs.is_empty() {
            return Ok(states);
        }
        let found = task.handle.multi_get(&refs, LAST_COMMIT).await?;
        if found.len() != wanted.len() {
            return Err(internal(format!(
                "{} state values for {} keys",
                found.len(),
                wanted.len()
            )));
        }
        for (at, value) in wanted.iter().zip(&found) {
            if let (Some(value), Some(state), Some(&raw_group)) =
                (value, states.get_mut(*at), raw_groups.get(*at))
            {
                *state = Some(self.decode(value, raw_group)?);
            }
        }
        Ok(states)
    }

    fn weight_overflow(&self) -> KrishivIvmWeightOverflow {
        KrishivIvmWeightOverflow {
            operator_id: self.spec.operator.0.to_string(),
            state_name: self.agg_name(),
        }
    }

    /// The error class of a failed state update or read of a group in key group `raw_group`.
    fn state_error(&self, error: AggStateError, raw_group: u16) -> KrishivError {
        error.into_error(self.spec.operator.0, &self.agg_name(), raw_group)
    }

    fn decode(&self, value: &[u8], raw_group: u16) -> Result<GroupState> {
        let body = self.agg.read_value(value)?;
        let state =
            GroupState::decode(&self.calls, body).map_err(|e| self.state_error(e, raw_group))?;
        // Only the global group has no representative.
        if state.rep().is_empty() != self.spec.key_types.is_empty() {
            return Err(corrupt(
                "an aggregate's state whose key columns are not the operator's",
            ));
        }
        Ok(state)
    }

    fn values(&self, state: &GroupState) -> Result<Values> {
        let calls = state.calls().iter().zip(&self.calls);
        calls.map(|(totals, call)| totals.emit(call)).collect()
    }

    /// Folds the changes of `touched` onto its groups' states.
    fn fold(
        &self,
        touched: &BTreeMap<Vec<u8>, Touched>,
        keys: &[Bytes],
        states: Vec<Option<GroupState>>,
        group_by: &[ArrayRef],
        variants: Option<&KeyVariants>,
    ) -> Result<Folded> {
        let keyed = !self.spec.key_types.is_empty();
        let mut result = Folded::default();
        for (((norm_key, group), key), before) in touched.iter().zip(keys).zip(states) {
            let mut after = before
                .clone()
                .unwrap_or_else(|| GroupState::new(&self.calls));
            let changes: Vec<(&[Option<i128>], i64)> = group
                .changes
                .iter()
                .filter(|(_, weight)| **weight != 0)
                .map(|(values, &weight)| {
                    let weight = i64::try_from(weight).map_err(|_| self.weight_overflow())?;
                    Ok((values.as_slice(), weight))
                })
                .collect::<Result<_>>()?;
            after
                .apply_delta(&changes)
                .map_err(|e| self.state_error(e, group.raw_group))?;
            let kept = !keyed || after.rows() != 0;
            if keyed && kept {
                match (variants, group.row) {
                    (Some(variants), _) => {
                        let rep = variants.rep(norm_key).ok_or_else(|| {
                            corrupt("a group with rows has no spelling of its key left")
                        })?;
                        if rep != after.rep() {
                            after.set_rep(rep.to_vec());
                        }
                    }
                    (None, Some(row)) if before.is_none() => after.set_rep(encode(group_by, row)?),
                    (None, _) => {}
                }
            }
            if before.as_ref() == Some(&after) || (before.is_none() && !kept) {
                continue;
            }
            if kept
                && after
                    .calls()
                    .iter()
                    .zip(&self.calls)
                    .any(|(t, c)| t.range_guard_hit(c))
            {
                result.range_guard_groups += 1;
            }
            let old = match &before {
                Some(state) => Some((state.rep().to_vec(), self.values(state)?)),
                None => None,
            };
            let new = if kept {
                Some((after.rep().to_vec(), self.values(&after)?))
            } else {
                None
            };
            if old != new {
                result
                    .rows
                    .extend(old.map(|(rep, values)| (rep, values, -1)));
                result
                    .rows
                    .extend(new.map(|(rep, values)| (rep, values, 1)));
            }
            let value = if kept {
                let mut value = Vec::from(self.agg.start_value(0));
                after
                    .encode(&self.calls, &mut value)
                    .map_err(|e| self.state_error(e, group.raw_group))?;
                Some(Bytes::from(value))
            } else {
                None
            };
            result.writes.push((key.clone(), value));
        }
        Ok(result)
    }

    /// The output Δ, `None` when no group changed its row.
    fn output(&self, rows: &[(Vec<u8>, Values, i64)]) -> Result<Option<Batch>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let mut columns = if self.key_fields.is_empty() {
            Vec::new()
        } else {
            let reps: Vec<&[u8]> = rows.iter().map(|(rep, ..)| rep.as_slice()).collect();
            decode_rows(&self.key_fields, &reps)
                .map_err(|e| corrupt(format!("a stored group key could not be decoded: {e}")))?
        };
        for (at, call) in self.calls.iter().enumerate() {
            let values: Values = rows
                .iter()
                .map(|(_, values, _)| values.get(at).copied().flatten())
                .collect();
            columns.push(emit_array(call, &values)?);
        }
        let weights = Int64Array::from_iter_values(rows.iter().map(|(.., weight)| *weight));
        let data =
            RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(|e| arrow_error(&e))?;
        Batch::with_weights(data, Weights::Column(weights)).map(Some)
    }

    /// Folds the held Δ onto the state and returns what changed. Nothing is written before every check passed.
    async fn evaluate(&self, task: &mut IncAggregateTask, touch_global: bool) -> Result<Evaluated> {
        let fields = self.spec.aggregate.input.fields();
        let num_rows: usize = task.pending.iter().map(Batch::num_rows).sum();
        let scratch = epoch_scratch(task.pending_bytes, num_rows)
            + num_rows * self.calls.len() * size_of::<Option<i128>>();
        if task.memory.try_grow(scratch).is_err() {
            return Ok(task.refused(scratch));
        }
        let (columns, weights) = if task.pending.is_empty() {
            let empty = fields.iter().map(|f| new_empty_array(f.data_type()));
            (empty.collect(), Vec::new())
        } else {
            concat(&task.pending, fields.len())?
        };
        // The stored representative is the key as Spark shows it: `-0.0` is `0.0`, every NaN the same one.
        let group_by = self
            .spec
            .aggregate
            .group_by
            .iter()
            .map(|&at| {
                let column = columns.get(at);
                normalize_floats(column.ok_or_else(|| internal("a grouping column is missing"))?)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut touched = self.touched(&columns, &weights, &group_by)?;
        if touch_global {
            let raw_group = u16::try_from(EMPTY_KEY_GROUP)
                .map_err(|_| internal("the global group's key group is out of range"))?;
            touched.entry(Vec::new()).or_insert_with(|| Touched {
                raw_group,
                ..Touched::default()
            });
        }
        let mut keys = Vec::with_capacity(touched.len());
        let mut own = Vec::with_capacity(touched.len());
        // A group is held twice while it is folded: as it was and as it becomes.
        let call_bytes: usize = self
            .calls
            .iter()
            .map(|call| CALL_BYTES + 2 * call.heap_bytes())
            .sum();
        let mut loaded = 0;
        for (norm_key, group) in &touched {
            let key_group = own_group(group.raw_group, &task.groups)?;
            let key = encode_key(key_group, self.agg.slot, norm_key);
            check_state_key_len(key.len(), self.spec.operator.0, &self.agg_name())?;
            loaded += GROUP_BYTES + 2 * key.len() + call_bytes;
            keys.push(key);
            own.push(key_group);
        }
        // Given back by `settle_memory`.
        if task.memory.try_grow(loaded).is_err() {
            return Ok(task.refused(loaded));
        }
        let raw_groups: Vec<u16> = touched.values().map(|group| group.raw_group).collect();
        let states = self.load(task, &keys, &raw_groups).await?;

        let mut variants = None;
        let mut variant_weights = Vec::new();
        if let Some(table) = &task.keys {
            let mut held = self.variants()?;
            for ((norm_key, &group), state) in touched.keys().zip(&own).zip(&states) {
                let handle = task.handle.as_ref();
                let missing = table
                    .load_entries(handle, norm_key, group, &mut task.memory, |key, weight| {
                        held.load_row(key, weight);
                    })
                    .await?;
                if let Some(missing) = missing {
                    return Ok(task.refused(missing));
                }
                if let Some(state) = state {
                    held.load_rep(norm_key.clone(), state.rep().to_vec());
                }
            }
            let delta = held.prepare(&group_by, &weights, self.spec.late)?;
            held.apply(&delta)?;
            let groups: BTreeMap<&Vec<u8>, KeyGroup> =
                touched.keys().zip(own.iter().copied()).collect();
            for (norm_key, row, _) in delta.rows() {
                let group = groups
                    .get(&norm_key.to_vec())
                    .copied()
                    .ok_or_else(|| internal("a key spelling outside the change"))?;
                let state_key = [norm_key, row].concat();
                let weight = held.weight(&state_key);
                let key = encode_key(group, table.place.slot, &state_key);
                variant_weights.push((key, weight));
            }
            variants = Some(held);
        }

        let result = self.fold(&touched, &keys, states, &group_by, variants.as_ref())?;
        let growth: usize = result
            .writes
            .iter()
            .map(|(key, value)| Overlay::entry_bytes(key, value.as_ref().unwrap_or(&Bytes::new())))
            .chain(
                variant_weights.iter().map(|(key, weight)| {
                    Overlay::entry_bytes(key, &weight_value(self.agg, *weight))
                }),
            )
            .chain(result.rows.iter().map(|(rep, values, _)| {
                2 * rep.len() + values.len() * size_of::<Option<i128>>() + size_of::<i64>()
            }))
            .sum();
        if task.memory.try_grow(growth).is_err() {
            return Ok(task.refused(growth));
        }
        let output = self.output(&result.rows)?;
        for (key, value) in result.writes {
            match value {
                Some(value) => task.agg.overlay.put(key, value),
                None => task.agg.overlay.delete(key),
            }
        }
        if let Some(table) = &mut task.keys {
            for (key, weight) in variant_weights {
                table.set_weight(key, weight);
            }
        }
        task.range_guard_groups += result.range_guard_groups;
        task.pending.clear();
        task.pending_bytes = 0;
        task.seeded = true;
        task.settle_memory();
        Ok(Evaluated::Done(output))
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut IncAggregateTask) -> Result<EmitStep> {
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached an incremental aggregate in {:?}",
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
        task.agg.stage(handle);
        if let Some(keys) = &mut task.keys {
            keys.stage(handle);
        }
        let snapshot = task.released.commit(handle, frame.epoch).await?;
        task.settle_memory();
        Ok(EmitStep::Done(Some(vec![snapshot])))
    }
}

impl StreamStateOp for StreamIncAggregate {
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
