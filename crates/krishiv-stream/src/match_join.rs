// SPDX-License-Identifier: Apache-2.0
//! The outer, semi, anti and existence joins of two change streams.
//!
//! The inner part of an outer join is [`StreamDeltaJoin`]'s. A row of a preserved side is shown on its own while it has
//! a match (semi), while it has none (anti, and an outer join's row padded with NULLs), or always, with a flag
//! (existence). Without a residual the stored rows of its key say which. With one, the matches of each preserved row are
//! counted in state, one more namespace per preserved side. Both are read as they were before the epoch, so the
//! arrangements take the epoch's changes last.

use std::slice;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, new_null_array};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_exec::JoinType;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::ivm::arrangement::{Arrangement, JoinedRow, joined_columns};
use krishiv_exec::ivm::match_count::{
    CandidatePairs, Keep, MatchCounts, candidate_pairs, key_matches,
};
use krishiv_exec::ivm::weighted::PreparedDelta;
use krishiv_exec::physical::StreamMatchJoinPlan;
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_state::StateNamespace;
use krishiv_types::batch::{Batch, Weights};

use crate::context::StreamTaskContext;
use crate::delta_join::{
    Joined, StreamDeltaJoin, StreamDeltaJoinSpec, Task, Touched, Writes, counted_batch, task_of,
    writes,
};
use crate::ivm_state::{Table, internal};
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
        Ok(Self {
            join,
            join_type,
            preserved,
            schema,
        })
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
        for counts in self.counts(&self.join.arrangements()?)? {
            let spec = &self.join.spec;
            let namespace = StateNamespace {
                query: ctx.query,
                operator: spec.operator,
                name: counts.state_name().to_owned().into(),
            };
            let table = Table::open(
                spec.backend.as_ref(),
                &spec.restore,
                namespace,
                &ctx.key_groups,
            )
            .await?;
            task.tables.push(table);
        }
        Ok(task)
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

    /// The stored match counts of the touched keys.
    async fn load_counts(
        &self,
        tables: &mut [Table],
        touched: &Touched,
        arrangements: &[Arrangement],
    ) -> Result<Vec<MatchCounts>> {
        let mut counts = self.counts(arrangements)?;
        for (counts, table) in counts
            .iter_mut()
            .zip(tables.iter_mut().skip(arrangements.len()))
        {
            for key in &touched.keys {
                for (row, weight) in table.entries(key, touched.group).await? {
                    counts.load(row, weight);
                }
            }
        }
        Ok(counts)
    }

    async fn evaluate(&self, task: &mut Task) -> Result<Option<Batch>> {
        let (changes, groups) = self.join.epoch_changes(task)?;
        let mut joined = Joined::default();
        let mut alone = Vec::new();
        let mut written: Vec<Writes> = vec![Vec::new(); task.tables.len()];
        let mut late_dropped = 0;
        for (raw, touched) in groups {
            let mut arrangements = self.join.load(&mut task.tables, &touched).await?;
            let (parts, deltas) = self.join.deltas(&changes, &touched, &arrangements)?;
            let mut counts = self
                .load_counts(&mut task.tables, &touched, &arrangements)
                .await?;
            let (stored, count_written) = written.split_at_mut(arrangements.len());

            for (position, &input) in self.preserved.iter().enumerate() {
                let sides = Sides::new(input, &arrangements, &deltas)?;
                let part = parts
                    .get(input)
                    .ok_or_else(|| internal("a preserved side without its changes"))?;
                let mut shown = match counts.get_mut(position) {
                    None => self.by_key(&sides)?,
                    Some(counts) => {
                        let (shown, delta) = self.by_count(&sides, counts, raw)?;
                        if let Some(written) = count_written.get_mut(position) {
                            written.extend(writes(&delta, touched.group, |key| counts.count(key)));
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
                        alone.push(self.preserved_batch(&sides, *keep, rows, raw)?);
                    }
                }
            }

            if self.is_outer() {
                self.join
                    .join(&mut arrangements, &deltas, raw, &mut joined)?;
            } else {
                for (arrangement, delta) in arrangements.iter_mut().zip(&deltas) {
                    arrangement.integrate(delta)?;
                }
            }
            for ((delta, arrangement), written) in deltas.iter().zip(&arrangements).zip(stored) {
                late_dropped += delta.late_retractions_dropped();
                written.extend(writes(delta, touched.group, |key| arrangement.weight(key)));
            }
        }
        // the residual may fail, so the state is written after the output is made
        let output = self.output(joined, alone)?;
        task.apply(written, late_dropped)?;
        Ok(output)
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
        if task.has_pending()
            && let Some(output) = self.evaluate(task).await?
        {
            return Ok(EmitStep::Batch(output));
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
