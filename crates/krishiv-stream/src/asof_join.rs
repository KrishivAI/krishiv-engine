// SPDX-License-Identifier: Apache-2.0
//! [`StreamAsOfJoin`]: the as-of join of two change streams (0.4 M1).
//!
//! Each left row goes with the nearest right row of its key, in one direction. Both inputs are kept in the order of
//! their as-of values ([`AsOf`]), so a change reads the rows of the keys it touches and matches again only the left
//! rows whose match it can move. The epoch's batches are held and the writes are made as in [`StreamDeltaJoin`].
//!
//! A residual condition is evaluated pair by pair, from the nearest right row on, because whether a farther row is
//! looked at depends on the answer.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, UInt32Array, new_null_array};
use arrow_schema::{Field, Fields, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::ivm::ordered::{AsOf, AsOfOptions, Candidate, JoinedMatch, OrderedBatch};
use krishiv_exec::rows::row_value::{RowValueError, decode_rows};
use krishiv_exec::{LocalState, OperatorOutput, Predicate, Result};
use krishiv_state::StateOperatorId;
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};

use crate::context::StreamTaskContext;
use crate::delta_join::{
    StreamDeltaJoin, StreamDeltaJoinSpec, Task, Touched, Writes, build_bytes, counted_batch,
    task_of, write_bytes, writes,
};
use crate::ivm_state::{Evaluated, Table, arrow_error, internal, resize, take_dropped};
use crate::late_rows::LateRows;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};

pub mod lower;
#[cfg(test)]
mod tests;

/// What a [`StreamAsOfJoin`] joins, and how.
#[derive(Debug, Clone)]
pub struct StreamAsOfJoinSpec {
    /// The two inputs, their `=` keys (none may be null-safe), the residual and the state. Its schema is both inputs'
    /// projected columns, left first, as the residual reads them.
    pub join: StreamDeltaJoinSpec,
    /// The left input's column with the as-of value.
    pub left_value: usize,
    /// The right input's column with the as-of value, of the left one's type.
    pub right_value: usize,
    /// The right input's columns that order the right rows of one value.
    pub ties: Vec<usize>,
    /// The nearest right value at or after the left one, instead of at or before it.
    pub forward: bool,
    /// Whether equal values match.
    pub allow_exact: bool,
    /// Whether a left row without a match is returned with NULLs.
    pub left_outer: bool,
}

/// The as-of join of two change streams (see the module).
#[derive(Debug)]
pub struct StreamAsOfJoin {
    /// Holds the epoch's batches. It reads each input's projection, then its value, then its ties.
    join: StreamDeltaJoin,
    keys: Vec<DataType>,
    value: DataType,
    ties: Vec<DataType>,
    options: AsOfOptions,
    residual: Option<Arc<dyn Predicate>>,
    /// The stored columns of the left and the right input.
    fields: [Fields; 2],
    /// What the residual reads.
    pairs: SchemaRef,
    schema: SchemaRef,
}

/// The type of `column` of an input.
pub(crate) fn column_type(schema: &SchemaRef, column: usize) -> Result<DataType> {
    let field = schema.fields().get(column).ok_or_else(|| {
        internal(format!(
            "an input of a stream as-of join has no column {column}"
        ))
    })?;
    DataType::from_arrow_field(field)
}

impl StreamAsOfJoin {
    /// The operator of `spec`.
    ///
    /// # Errors
    /// An internal error for other than two inputs, a null-safe key, as-of values of two types, a column that does not
    /// exist, a schema of another width, and for what [`StreamDeltaJoin::new`] refuses.
    pub fn new(spec: StreamAsOfJoinSpec) -> Result<Self> {
        let StreamAsOfJoinSpec {
            mut join,
            left_value,
            right_value,
            ties,
            forward,
            allow_exact,
            left_outer,
        } = spec;
        if join.null_safe.contains(&true) {
            return Err(internal("a stream as-of join compares its keys with `=`"));
        }
        let [left, right] = join.inputs.as_mut_slice() else {
            return Err(internal(format!(
                "a stream as-of join has two inputs, not {}",
                join.inputs.len()
            )));
        };
        let value = column_type(&left.schema, left_value)?;
        let other = column_type(&right.schema, right_value)?;
        if !value.equals_structurally(&other, true) {
            return Err(internal(format!(
                "a stream as-of join compares a value of {value} with one of {other}"
            )));
        }
        let keys = left
            .keys
            .iter()
            .map(|&key| column_type(&left.schema, key))
            .collect::<Result<Vec<_>>>()?;
        let tie_types = ties
            .iter()
            .map(|&tie| column_type(&right.schema, tie))
            .collect::<Result<Vec<_>>>()?;
        let stored = [left.projection.len(), right.projection.len()];
        let pairs = Arc::clone(&join.schema);
        if pairs.fields().len() != stored.iter().sum::<usize>() {
            return Err(internal(format!(
                "a stream as-of join returns {stored:?} columns, its schema has {}",
                pairs.fields().len()
            )));
        }
        left.projection.push(left_value);
        right.projection.push(right_value);
        right.projection.extend(ties);

        let mut wide = Vec::new();
        for side in [&*left, &*right] {
            for &column in &side.projection {
                let field = side.schema.fields().get(column).ok_or_else(|| {
                    internal(format!(
                        "an input of a stream as-of join has no column {column}"
                    ))
                })?;
                wide.push(Arc::clone(field));
            }
        }
        join.schema = Arc::new(Schema::new(wide));
        let residual = join.residual.take();
        let join = StreamDeltaJoin::over(join)?;
        let [left, right] = join.fields.as_slice() else {
            return Err(internal("a stream as-of join has two inputs"));
        };
        let [left_width, right_width] = stored;
        let fields: [Fields; 2] = [
            left.iter().take(left_width).cloned().collect(),
            right.iter().take(right_width).cloned().collect(),
        ];
        let padded = |field: &Arc<Field>| {
            let nullable = left_outer || field.is_nullable();
            Arc::new(field.as_ref().clone().with_nullable(nullable))
        };
        let schema = Arc::new(Schema::new(
            fields[0]
                .iter()
                .cloned()
                .chain(fields[1].iter().map(padded))
                .collect::<Vec<_>>(),
        ));
        let op = Self {
            options: AsOfOptions {
                forward,
                allow_exact,
                left_outer,
                conditional: residual.is_some(),
            },
            join,
            keys,
            value,
            ties: tie_types,
            residual,
            fields,
            pairs,
            schema,
        };
        // A type without an encoding, or a state without a slot, fails here and not in the first epoch.
        op.tables()?;
        Ok(op)
    }

    /// The names of the states of an as-of join on `keys` and of `value`, whose right rows of one value are in the
    /// order of `ties`: the left input's rows, then the right one's.
    ///
    /// # Errors
    /// An internal error for a type that has no state key.
    pub fn state_names(
        operator: StateOperatorId,
        keys: &[DataType],
        value: &DataType,
        ties: &[DataType],
        options: AsOfOptions,
    ) -> Result<Vec<String>> {
        let state = AsOf::new(operator.0, keys, value, ties, options)?;
        Ok(state.state_names().map(str::to_owned).into())
    }

    /// The state of one key group, empty.
    fn state(&self) -> Result<AsOf> {
        AsOf::new(
            self.join.spec.operator.0,
            &self.keys,
            &self.value,
            &self.ties,
            self.options,
        )
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<Task> {
        self.join.start_with(self.tables()?, ctx).await
    }

    /// The left and the right state's table, empty.
    fn tables(&self) -> Result<Vec<Table>> {
        self.join.tables_of(self.state()?.state_names().into_iter())
    }

    /// Loads the stored rows of the touched keys; returns the bytes that are missing when the pool refuses them.
    async fn load(task: &mut Task, touched: &Touched, state: &mut AsOf) -> Result<Option<usize>> {
        let Task {
            handle,
            tables,
            memory,
            ..
        } = task;
        let handle = handle.as_ref();
        let [left, right] = tables.as_slice() else {
            return Err(internal("a stream as-of join has two states"));
        };
        for key in &touched.keys {
            let missing = left
                .load_entries(handle, key, touched.group, memory, |row, weight| {
                    state.load_left(row, weight);
                })
                .await?;
            if missing.is_some() {
                return Ok(missing);
            }
            let missing = right
                .load_entries(handle, key, touched.group, memory, |row, weight| {
                    state.load_right(row, weight);
                })
                .await?;
            if missing.is_some() {
                return Ok(missing);
            }
        }
        Ok(None)
    }

    /// Stored rows of input `side` as columns. `names` are the two states' names and `raw` the key group, for a row
    /// that does not decode.
    fn decode(
        &self,
        side: usize,
        rows: &[&[u8]],
        names: [&str; 2],
        raw: u16,
    ) -> Result<Vec<ArrayRef>> {
        let (Some(fields), Some(name)) = (self.fields.get(side), names.get(side)) else {
            return Err(internal("a stream as-of join has two inputs"));
        };
        decode_rows(fields, rows).map_err(|e| match e {
            RowValueError::Unsupported(_) => internal(format!("rows of {name}: {e}")),
            e => e.into_state_corrupt(self.join.spec.operator.0, name, raw),
        })
    }

    /// Whether the residual takes a left and a right row for each other.
    fn accepts(&self, left: &[u8], right: &[u8], names: [&str; 2], raw: u16) -> Result<Candidate> {
        let Some(residual) = &self.residual else {
            return Ok(Candidate::Match);
        };
        let mut columns = self.decode(0, &[left], names, raw)?;
        columns.extend(self.decode(1, &[right], names, raw)?);
        let mask = residual.evaluate(&counted_batch(&self.pairs, columns, 1)?)?;
        // A NULL condition is no match, as in a WHERE.
        let holds = mask.len() == 1 && mask.is_valid(0) && mask.value(0);
        Ok(if holds {
            Candidate::Match
        } else {
            Candidate::Skip
        })
    }

    /// Changed matches as rows of the output.
    fn output(&self, matches: &[JoinedMatch], names: [&str; 2], raw: u16) -> Result<Batch> {
        let left: Vec<&[u8]> = matches.iter().map(|m| m.left.as_slice()).collect();
        let mut columns = self.decode(0, &left, names, raw)?;
        let right: Vec<&[u8]> = matches.iter().filter_map(|m| m.right.as_deref()).collect();
        if right.is_empty() {
            let nulls = self.fields[1].iter();
            columns.extend(nulls.map(|f| new_null_array(f.data_type(), matches.len())));
        } else {
            let found = self.decode(1, &right, names, raw)?;
            let mut next = 0_u32..;
            let index: UInt32Array = matches
                .iter()
                .map(|m| m.right.as_ref().and_then(|_| next.next()))
                .collect();
            for column in found {
                let column = arrow_select::take::take(column.as_ref(), &index, None)
                    .map_err(|e| arrow_error(&e))?;
                columns.push(column);
            }
        }
        let data = counted_batch(&self.schema, columns, matches.len())?;
        let weights = Int64Array::from_iter_values(matches.iter().map(|m| m.weight));
        Batch::with_weights(data, Weights::Column(weights))
    }

    /// The join's change for the held batches, which it adds to the state; `None` when no row changed.
    async fn evaluate(&self, task: &mut Task) -> Result<Evaluated> {
        if let Some(missing) = task.charge_epoch() {
            return Ok(task.refused(missing));
        }
        // What stays charged from one key group to the next.
        let mut kept = task.memory.size();
        let (changes, groups) = self.join.epoch_changes(task)?;
        let mut output = Vec::new();
        let mut output_bytes = 0;
        let mut written: Vec<Writes> = vec![Vec::new(); task.tables.len()];
        let mut late_dropped = 0;
        for (raw, touched) in groups {
            let mut state = self.state()?;
            let names = state.state_names().map(str::to_owned);
            let names = [names[0].as_str(), names[1].as_str()];
            if let Some(missing) = Self::load(task, &touched, &mut state).await? {
                return Ok(task.refused(missing));
            }
            let ([left, right], [left_rows, right_rows]) =
                (changes.as_slice(), touched.rows.as_slice())
            else {
                return Err(internal("a stream as-of join has two inputs"));
            };
            let parts = [left.take(left_rows)?, right.take(right_rows)?];
            let batch = |side: usize| {
                let (part, width) = (&parts[side], self.fields[side].len());
                let (columns, sort) = part.rows.split_at(width);
                OrderedBatch {
                    key: &part.keys,
                    sort,
                    columns,
                    weights: &part.weights,
                }
            };
            let delta = state.prepare(&batch(0), &batch(1), self.join.spec.late)?;

            // The left rows to match again: their keys, and each row in the changes of both states.
            let changed: usize = delta.sides()[0]
                .rows()
                .map(|(key, row, _)| key.len() + row.len())
                .sum();
            let loaded = task.memory.size().saturating_sub(kept + output_bytes);
            if let Some(missing) = task.charge(3 * (loaded + changed)) {
                return Ok(task.refused(missing));
            }
            let mut missing = None;
            let memory = &mut task.memory;
            let matches = state.apply(&delta, |left, right| {
                let answer = self.accepts(left, right, names, raw)?;
                if answer == Candidate::Match {
                    let bytes = left.len() + right.len();
                    if memory.try_grow(bytes).is_err() {
                        missing = Some(bytes);
                        return Err(internal("no memory for the rows of an as-of join"));
                    }
                }
                Ok(answer)
            });
            // The state of this key group goes with the refusal; the tables hold nothing of it yet.
            if let Some(missing) = missing {
                return Ok(task.refused(missing));
            }
            let matches = matches?;

            late_dropped += delta.late_retractions_dropped();
            let [left_weight, right_weight] = state.weights();
            let [left_delta, right_delta] = delta.sides();
            let [left_table, right_table] = task.tables.as_slice() else {
                return Err(internal("a stream as-of join has two states"));
            };
            let places = [left_table.place, right_table.place];
            let new = [
                writes(left_delta, places[0], touched.group, left_weight),
                writes(right_delta, places[1], touched.group, right_weight),
            ];
            for ((written, new), place) in written.iter_mut().zip(new).zip(places) {
                kept += write_bytes(place, &new);
                written.extend(new);
            }
            if !matches.is_empty() {
                let bytes = matches
                    .iter()
                    .map(|m| m.left.len() + m.right.as_ref().map_or(0, Vec::len))
                    .sum();
                let width = self.schema.fields().len();
                if let Some(missing) = task.charge(build_bytes(matches.len(), bytes, width)) {
                    return Ok(task.refused(missing));
                }
                let batch = self.output(&matches, names, raw)?;
                output_bytes +=
                    batch.data().get_array_memory_size() + batch.num_rows() * size_of::<i64>();
                output.push(batch);
            }
            if let Some(missing) = resize(&mut task.memory, kept + output_bytes) {
                return Ok(task.refused(missing));
            }
        }
        // The batches are copied into one.
        if let Some(missing) = task.charge(output_bytes) {
            return Ok(task.refused(missing));
        }
        let output = if output.is_empty() {
            None
        } else {
            Some(Batch::concat(&self.schema, &output)?)
        };
        // The residual may fail, so the state is written after the output is made.
        task.apply(written, late_dropped);
        Ok(Evaluated::Done(output))
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut Task) -> Result<EmitStep> {
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream as-of join in {:?}",
                frame.epoch, task.epoch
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

impl StreamStateOp for StreamAsOfJoin {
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

    fn process(&self, input: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        self.join.hold(input, batch, task_of(local)?)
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
            |task| take_dropped(self.join.spec.operator, &mut task.late_dropped),
        )
    }
}
