// SPDX-License-Identifier: Apache-2.0
//! The outer, semi, anti and existence joins of two change streams.
//!
//! The inner part of an outer join is [`StreamDeltaJoin`]'s. A row of a preserved side is shown on its own while it has
//! a match (semi), while it has none (anti, and an outer join's row padded with NULLs), or always, with a flag
//! (existence). Without a residual the stored rows of its key say which. With one, the matches of each preserved row are
//! counted in state, one more state per preserved side. Both are read as they were before the epoch, so the
//! arrangements take the epoch's changes last.

use std::slice;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, new_null_array};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_exec::JoinType;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::ivm::arrangement::{Arrangement, JoinKey, JoinedRow, joined_columns};
use krishiv_exec::ivm::match_count::{
    CandidatePairs, Keep, MatchCounts, candidate_pairs, key_matches,
};
use krishiv_exec::ivm::weighted::PreparedDelta;
use krishiv_exec::physical::StreamMatchJoinPlan;
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_state::StateOperatorId;
use krishiv_types::batch::{Batch, Weights};

use crate::context::StreamTaskContext;
use crate::delta_join::{
    Joined, StreamDeltaJoin, StreamDeltaJoinSpec, Task, Touched, Writes, build_bytes,
    counted_batch, joined_size, task_of, write_bytes, writes,
};
use crate::ivm_state::{Evaluated, Table, internal, resize};
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};

pub mod lower;
#[cfg(test)]
mod tests;

/// The rows a barrier shows on their own, by which of them are kept.
type ShownRows = Vec<(Keep, Vec<JoinedRow>)>;

/// What a [`StreamMatchJoin`] joins, and how.
#[derive(Debug, Clone)]
pub struct StreamMatchJoinSpec {
    /// The two inputs, their keys, the residual and the state. Its schema is both inputs' projected columns, left first,
    /// whatever the join type returns: the residual reads them all.
    pub join: StreamDeltaJoinSpec,
    /// The join type: outer, left semi, left anti or existence.
    pub join_type: JoinType,
}

/// The outer, semi, anti or existence join of two change streams.
#[derive(Debug)]
pub struct StreamMatchJoin {
    join: StreamDeltaJoin,
    join_type: JoinType,
    preserved: &'static [usize],
    schema: SchemaRef,
}

/// A preserved side of one key group, and the side it is matched with.
struct Sides<'a> {
    input: usize,
    side: &'a Arrangement,
    side_delta: &'a PreparedDelta,
    other: &'a Arrangement,
    other_delta: &'a PreparedDelta,
}

impl<'a> Sides<'a> {
    fn new(
        input: usize,
        arrangements: &'a [Arrangement],
        deltas: &'a [PreparedDelta],
    ) -> Result<Self> {
        let ([left, right], [left_delta, right_delta]) = (arrangements, deltas) else {
            return Err(internal("a stream match join has two inputs"));
        };
        Ok(if input == 0 {
            Self {
                input,
                side: left,
                side_delta: left_delta,
                other: right,
                other_delta: right_delta,
            }
        } else {
            Self {
                input,
                side: right,
                side_delta: right_delta,
                other: left,
                other_delta: left_delta,
            }
        })
    }

    /// Both sides, left first.
    fn in_order(&self) -> [&'a Arrangement; 2] {
        if self.input == 0 {
            [self.side, self.other]
        } else {
            [self.other, self.side]
        }
    }
}

impl StreamMatchJoin {
    /// The operator of `spec`.
    ///
    /// # Errors
    /// An internal error for a join type that shows no row by its matches (an inner join is [`StreamDeltaJoin`]'s), for
    /// other than two inputs, and for what [`StreamDeltaJoin::new`] refuses.
    pub fn new(spec: StreamMatchJoinSpec) -> Result<Self> {
        let StreamMatchJoinSpec { join, join_type } = spec;
        let Some(preserved) = StreamMatchJoinPlan::preserves(join_type) else {
            return Err(internal(format!(
                "a stream match join cannot run a {join_type:?} join"
            )));
        };
        let join = StreamDeltaJoin::new(join)?;
        let [left, right] = join.fields.as_slice() else {
            return Err(internal(format!(
                "a stream match join has two inputs, not {}",
                join.fields.len()
            )));
        };
        let schema = Arc::new(Schema::new(output_fields(join_type, left, right)));
        let join = Self {
            join,
            join_type,
            preserved,
            schema,
        };
        // A state without a slot fails here and not in the first epoch.
        join.count_tables()?;
        Ok(join)
    }

    /// The names of the states of a join of `join_type` on `keys`: both inputs' rows, then, for a join with a
    /// `residual`, the match counts of each preserved side.
    ///
    /// # Errors
    /// An internal error when a key's type has no state key.
    pub fn state_names(
        operator: StateOperatorId,
        join_type: JoinType,
        residual: bool,
        keys: &[JoinKey],
    ) -> Result<Vec<String>> {
        let mut names = StreamDeltaJoin::state_names(operator, 2, keys)?;
        if residual {
            for &input in StreamMatchJoinPlan::preserves(join_type).unwrap_or_default() {
                let side = Arrangement::new(operator.0, input, 0, keys)?;
                names.push(MatchCounts::new(&side, input).state_name().to_owned());
            }
        }
        Ok(names)
    }

    /// Which rows of a preserved side the join shows on their own.
    fn shows(&self) -> &'static [Keep] {
        match self.join_type {
            JoinType::LeftSemi => &[Keep::Matched],
            JoinType::Existence => &[Keep::Matched, Keep::Unmatched],
            _ => &[Keep::Unmatched],
        }
    }

    /// Whether the joined rows are part of the result, next to the preserved ones.
    fn is_outer(&self) -> bool {
        matches!(
            self.join_type,
            JoinType::LeftOuter | JoinType::RightOuter | JoinType::FullOuter
        )
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<Task> {
        let mut task = self.join.start(ctx).await?;
        task.tables.extend(self.count_tables()?);
        Ok(task)
    }

    /// The table of each preserved side's match counts, empty.
    fn count_tables(&self) -> Result<Vec<Table>> {
        let layout = &self.join.spec.layout;
        self.counts(&self.join.arrangements()?)?
            .iter()
            .map(|counts| Ok(Table::new(layout.place(counts.state_name())?)))
            .collect()
    }

    /// Empty match counts, one for each preserved side: none without a residual.
    fn counts(&self, arrangements: &[Arrangement]) -> Result<Vec<MatchCounts>> {
        if self.join.spec.residual.is_none() {
            return Ok(Vec::new());
        }
        let side = |&input: &usize| {
            let side = arrangements
                .get(input)
                .ok_or_else(|| internal("a preserved side without an arrangement"))?;
            Ok(MatchCounts::new(side, input))
        };
        self.preserved.iter().map(side).collect()
    }

    /// Loads the stored match counts of the touched keys; returns the bytes that are missing when the pool refuses
    /// them. Their tables follow those of the `inputs`.
    async fn load_counts(
        task: &mut Task,
        touched: &Touched,
        inputs: usize,
        counts: &mut [MatchCounts],
    ) -> Result<Option<usize>> {
        let handle = task.handle.as_ref();
        for (counts, table) in counts.iter_mut().zip(task.tables.iter().skip(inputs)) {
            for key in &touched.keys {
                let missing = table
                    .load_entries(
                        handle,
                        key,
                        touched.group,
                        &mut task.memory,
                        |row, weight| {
                            counts.load(row, weight);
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

    /// What a key group's joined, candidate and shown rows take while they are built: at most every row of a side
    /// is shown on its own, and at most every changed pair is a candidate or a joined row.
    fn scratch(&self, arrangements: &[Arrangement], deltas: &[PreparedDelta]) -> usize {
        let width = self.join.spec.schema.fields().len();
        let outer = self.is_outer() || self.join.spec.residual.is_some();
        let pairs = if outer {
            let (rows, bytes) = joined_size(arrangements, deltas);
            build_bytes(rows, bytes, width)
        } else {
            0
        };
        let shown = self.preserved.iter().map(|&input| {
            let stored = arrangements.get(input).into_iter();
            let stored = stored.flat_map(|side| side.entries().map(|(key, _)| key.len()));
            let changed = deltas.get(input).into_iter();
            let changed = changed.flat_map(|delta| delta.rows().map(|(_, row, _)| row.len()));
            let (rows, bytes) = stored
                .chain(changed)
                .fold((0, 0), |(rows, bytes), size| (rows + 1, bytes + size));
            build_bytes(rows, bytes, width)
        });
        shown.fold(pairs, usize::saturating_add)
    }

    async fn evaluate(&self, task: &mut Task) -> Result<Evaluated> {
        if let Some(missing) = task.charge_epoch() {
            return Ok(task.refused(missing));
        }
        // What stays charged from one key group to the next.
        let mut kept = task.memory.size();
        let mut alone_bytes = 0;
        let (changes, groups) = self.join.epoch_changes(task)?;
        let mut joined = Joined::default();
        let mut alone = Vec::new();
        let mut written: Vec<Writes> = vec![Vec::new(); task.tables.len()];
        let mut late_dropped = 0;
        for (raw, touched) in groups {
            let mut arrangements = self.join.arrangements()?;
            if let Some(missing) = self.join.load(task, &touched, &mut arrangements).await? {
                return Ok(task.refused(missing));
            }
            let (parts, deltas) = self.join.deltas(&changes, &touched, &arrangements)?;
            let mut counts = self.counts(&arrangements)?;
            let inputs = arrangements.len();
            if let Some(missing) = Self::load_counts(task, &touched, inputs, &mut counts).await? {
                return Ok(task.refused(missing));
            }
            if let Some(missing) = task.charge(self.scratch(&arrangements, &deltas)) {
                return Ok(task.refused(missing));
            }
            let (stored, count_written) = written.split_at_mut(inputs);
            let count_tables = task.tables.get(inputs..).unwrap_or_default();

            for (position, &input) in self.preserved.iter().enumerate() {
                let sides = Sides::new(input, &arrangements, &deltas)?;
                let part = parts
                    .get(input)
                    .ok_or_else(|| internal("a preserved side without its changes"))?;
                let mut shown = match counts.get_mut(position) {
                    None => self.by_key(&sides)?,
                    Some(counts) => {
                        let (shown, delta) = self.by_count(&sides, counts, raw)?;
                        let table = count_tables.get(position);
                        if let Some((written, table)) = count_written.get_mut(position).zip(table) {
                            let place = table.place;
                            let new = writes(&delta, place, touched.group, |key| counts.count(key));
                            kept += write_bytes(place, &new);
                            written.extend(new);
                        }
                        shown
                    }
                };
                for (keep, rows) in &mut shown {
                    // a row whose key has a NULL matches nothing and is in no arrangement
                    if matches!(keep, Keep::Unmatched) {
                        rows.extend(sides.side.null_key_rows(
                            &part.keys,
                            &part.rows,
                            &part.weights,
                        )?);
                    }
                    if !rows.is_empty() {
                        let batch = self.preserved_batch(&sides, *keep, rows, raw)?;
                        alone_bytes += batch.data().get_array_memory_size()
                            + batch.num_rows() * size_of::<i64>();
                        alone.push(batch);
                    }
                }
            }

            if self.is_outer() {
                kept += self
                    .join
                    .join(&mut arrangements, &deltas, raw, &mut joined)?;
            } else {
                for (arrangement, delta) in arrangements.iter_mut().zip(&deltas) {
                    arrangement.integrate(delta)?;
                }
            }
            for (((delta, arrangement), table), written) in deltas
                .iter()
                .zip(&arrangements)
                .zip(&task.tables)
                .zip(stored)
            {
                late_dropped += delta.late_retractions_dropped();
                let new = writes(delta, table.place, touched.group, |key| {
                    arrangement.weight(key)
                });
                kept += write_bytes(table.place, &new);
                written.extend(new);
            }
            if let Some(missing) = resize(&mut task.memory, kept + alone_bytes) {
                return Ok(task.refused(missing));
            }
        }
        // the joined rows are copied once more, next to the rows shown on their own
        let output_bytes = 2 * joined.output_bytes() + alone_bytes;
        if let Some(missing) = task.charge(output_bytes) {
            return Ok(task.refused(missing));
        }
        // the residual may fail, so the state is written after the output is made
        let output = self.output(joined, alone)?;
        task.apply(written, late_dropped);
        Ok(Evaluated::Done(output))
    }

    /// The changes of the rows shown on their own when any row of the same key is a match.
    fn by_key(&self, sides: &Sides<'_>) -> Result<ShownRows> {
        let rows = |&keep: &Keep| {
            let rows = key_matches(
                sides.side,
                sides.side_delta,
                sides.other,
                sides.other_delta,
                keep,
            )?;
            Ok((keep, rows))
        };
        self.shows().iter().map(rows).collect()
    }

    /// The changes of the rows shown on their own when the residual decides what a match is, and the changes of the
    /// match counts, which `counts` has taken.
    fn by_count(
        &self,
        sides: &Sides<'_>,
        counts: &mut MatchCounts,
        raw: u16,
    ) -> Result<(ShownRows, PreparedDelta)> {
        let candidates = candidate_pairs(
            sides.side,
            sides.side_delta,
            sides.other,
            sides.other_delta,
            sides.input,
        )?;
        let matched = self.matched(&candidates, sides, raw)?;
        let mut shown = Vec::new();
        let mut change = None;
        for &keep in self.shows() {
            let (rows, delta) =
                counts.apply(&candidates, &matched, sides.side, sides.side_delta, keep)?;
            shown.push((keep, rows));
            // the same for every `keep`
            change = Some(delta);
        }
        let change = change.ok_or_else(|| internal("a stream match join that shows no rows"))?;
        counts.integrate(&change)?;
        Ok((shown, change))
    }

    /// Which candidate pairs pass the residual.
    fn matched(
        &self,
        candidates: &CandidatePairs,
        sides: &Sides<'_>,
        raw: u16,
    ) -> Result<BooleanArray> {
        let Some(residual) = &self.join.spec.residual else {
            return Err(internal("match counts without a residual"));
        };
        if candidates.pairs.is_empty() {
            return Ok(BooleanArray::from(Vec::<bool>::new()));
        }
        let (columns, weights) =
            joined_columns(&candidates.pairs, &sides.in_order(), &self.join.fields, raw)?;
        residual.evaluate(&counted_batch(
            &self.join.spec.schema,
            columns,
            weights.len(),
        )?)
    }

    /// Rows of a preserved side as rows of the output.
    fn preserved_batch(
        &self,
        sides: &Sides<'_>,
        keep: Keep,
        rows: &[JoinedRow],
        raw: u16,
    ) -> Result<Batch> {
        let [left, right] = self.join.fields.as_slice() else {
            return Err(internal("a stream match join has two inputs"));
        };
        let (own, other) = if sides.input == 0 {
            (left, right)
        } else {
            (right, left)
        };
        let (mut columns, weights) =
            joined_columns(rows, &[sides.side], slice::from_ref(own), raw)?;
        let count = weights.len();
        if self.is_outer() {
            let nulls = other
                .iter()
                .map(|field| new_null_array(field.data_type(), count));
            columns = if sides.input == 0 {
                columns.into_iter().chain(nulls).collect()
            } else {
                nulls.chain(columns).collect()
            };
        } else if self.join_type == JoinType::Existence {
            columns.push(Arc::new(BooleanArray::from(vec![
                matches!(keep, Keep::Matched);
                count
            ])) as ArrayRef);
        }
        let data = counted_batch(&self.schema, columns, count)?;
        Batch::with_weights(data, Weights::Column(Int64Array::from(weights)))
    }

    /// The joined rows that pass the residual, and the rows shown on their own.
    fn output(&self, joined: Joined, alone: Vec<Batch>) -> Result<Option<Batch>> {
        let mut batches = alone;
        if let Some(joined) = self.join.output(joined)? {
            let (data, weights) = joined.into_parts();
            let rows = data.num_rows();
            let data: RecordBatch = counted_batch(&self.schema, data.columns().to_vec(), rows)?;
            batches.push(Batch::with_weights(data, weights)?);
        }
        if batches.is_empty() {
            return Ok(None);
        }
        Ok(Some(Batch::concat(&self.schema, &batches)?))
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut Task) -> Result<EmitStep> {
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream match join in {:?}",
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

    /// The late retractions dropped so far, under a policy that drops them.
    ///
    /// # Errors
    /// An internal error when `local` is not this operator's state.
    pub fn late_dropped(&self, local: &mut LocalState) -> Result<u64> {
        Ok(task_of(local)?.late_dropped)
    }
}

/// The output columns of a join of `left` and `right`.
fn output_fields(join_type: JoinType, left: &Fields, right: &Fields) -> Vec<Field> {
    let side = |fields: &Fields, padded: bool| -> Vec<Field> {
        let field = |field: &Arc<Field>| {
            let nullable = padded || field.is_nullable();
            field.as_ref().clone().with_nullable(nullable)
        };
        fields.iter().map(field).collect()
    };
    let both =
        |left_padded, right_padded| [side(left, left_padded), side(right, right_padded)].concat();
    match join_type {
        JoinType::LeftOuter => both(false, true),
        JoinType::RightOuter => both(true, false),
        JoinType::FullOuter => both(true, true),
        JoinType::Existence => {
            let mut fields = side(left, false);
            fields.push(Field::new("exists", DataType::Boolean, false));
            fields
        }
        _ => side(left, false),
    }
}

impl StreamStateOp for StreamMatchJoin {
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
}
