// SPDX-License-Identifier: Apache-2.0
//! `FinalizeProject`: a `Project` whose items include
//! [`ResolvedExpr::FinalizeState`](krishiv_plan::ResolvedExpr) (design F-C2b
//! (b)). Each such item is an aggregate call's final step over one row's
//! state columns, computed with the final phase's own accumulator: per batch,
//! the call's accumulator for `n` groups, a merge of the state columns with
//! group ids `0..n` (no hash, no table), then its results. So overflow
//! checks, ANSI errors and result types are the final aggregate's.
//!
//! **Memory.** Before the merges the operator reserves the state columns'
//! Arrow sizes (`NeedMemory` when the pool refuses, the batch untouched);
//! after each merge it settles the reservation to cover the accumulator's
//! size, and it shrinks to zero once the batch is out. There is no spill
//! path: one batch bounds it.
//!
//! **Weights.** Its input rows are aggregate outputs, which carry weight 1; a
//! row with any other weight is refused (`KRISHIV_INTERNAL_ERROR`), so an
//! incremental plan fails loudly instead of finalising a retraction.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use super::accumulator::Accumulator;
use super::sink::unit_weights;
use super::{AggregateExpr, AggregateFunction};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::operator::{LocalState, Operator, OperatorOutput};
use crate::operators::ScalarExpr;
use crate::operators::{PartitionState, ProjectItem, local_mut};

/// One call's final step over state columns.
#[derive(Debug)]
pub(crate) struct FinalizeCall {
    /// The state columns, in the call's order.
    states: Vec<Arc<dyn ScalarExpr>>,
    /// The merging aggregate (its arguments are `0..states.len()`).
    expr: AggregateExpr,
    /// `spark.sql.ansi.enabled`.
    ansi: bool,
    /// The release's rules for the statistical aggregates.
    moments: super::MomentRules,
    /// The result column's type and nullability.
    field: Field,
}

impl FinalizeCall {
    /// The final step of `expr` over `states`, named `name`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for an aggregate UDF (its states never merge) or a
    /// merge that does not read one column per state.
    pub(crate) fn try_new(
        name: &str,
        states: Vec<Arc<dyn ScalarExpr>>,
        expr: AggregateExpr,
        ansi: bool,
        moments: super::MomentRules,
        nullable: bool,
    ) -> Result<Self> {
        if matches!(expr.function, AggregateFunction::Udf(_)) || expr.args.len() != states.len() {
            return Err(internal(format!("{name} cannot finalize its states")));
        }
        let field = Field::new(name, expr.result_type()?, nullable);
        Ok(Self {
            states,
            expr,
            ansi,
            moments,
            field,
        })
    }

    fn accumulator(&self) -> Result<Accumulator> {
        let acc = Accumulator::new(&self.expr, self.ansi)?;
        Ok(acc.moment_rules(self.moments).in_phases())
    }
}

/// One output column of a [`FinalizeProject`].
#[derive(Debug)]
pub(crate) enum FinalizeItem {
    /// A plain projection item.
    Plain(ProjectItem),
    /// A call's final step.
    Finalize(Box<FinalizeCall>),
}

/// A projection with [`FinalizeItem::Finalize`] items (see the module docs).
/// Row count and weights pass through.
#[derive(Debug)]
pub(crate) struct FinalizeProject {
    items: Vec<FinalizeItem>,
    schema: SchemaRef,
}

/// A driver's state: the partition index and the reservation of the batch
/// being finalised (empty between batches).
struct Local {
    partition: PartitionState,
    reservation: Reservation,
}

impl FinalizeProject {
    /// A projection of batches of schema `input`, output column `i`
    /// nullable if `nullable[i]` (or its item's own nullability).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if a column index is out of range or `nullable` is
    /// not one flag per item.
    pub(crate) fn try_new(
        input: &SchemaRef,
        items: Vec<FinalizeItem>,
        nullable: Option<&[bool]>,
    ) -> Result<Arc<Self>> {
        if nullable.is_some_and(|n| n.len() != items.len()) {
            return Err(internal(
                "one nullability flag per projected column".to_owned(),
            ));
        }
        let mut fields = Vec::with_capacity(items.len());
        for (i, item) in items.iter().enumerate() {
            let field = match item {
                FinalizeItem::Plain(ProjectItem::Column { index, name }) => {
                    let field = input
                        .fields()
                        .get(*index)
                        .ok_or_else(|| internal(format!("project index {index} out of range")))?;
                    match name {
                        Some(n) => field.as_ref().clone().with_name(n),
                        None => field.as_ref().clone(),
                    }
                }
                FinalizeItem::Plain(ProjectItem::Expr { name, expr }) => {
                    Field::new(name, expr.data_type(), expr.nullable())
                }
                FinalizeItem::Finalize(call) => call.field.clone(),
            };
            let forced = nullable.and_then(|n| n.get(i)).copied().unwrap_or(false);
            fields.push(field.clone().with_nullable(field.is_nullable() || forced));
        }
        let schema = Arc::new(Schema::new_with_metadata(fields, input.metadata().clone()));
        Ok(Arc::new(Self { items, schema }))
    }

    /// The finalised projection of `input`, read by `partition`, under
    /// `reservation`: `Ok(Err(bytes))` when the pool refused `bytes`, with
    /// nothing kept.
    fn project(
        &self,
        input: &Batch,
        partition: u32,
        reservation: &mut Reservation,
    ) -> Result<std::result::Result<Batch, usize>> {
        if !unit_weights(input.weights()) {
            return Err(internal(
                "a finalisation of aggregate states over rows with weights other than 1".to_owned(),
            ));
        }
        let rows = input.num_rows();
        let data = input.data();
        // Every call's state columns, reserved before any merge.
        let mut states: Vec<Option<Vec<ArrayRef>>> = Vec::with_capacity(self.items.len());
        let mut state_bytes = 0_usize;
        for item in &self.items {
            states.push(match item {
                FinalizeItem::Finalize(call) => {
                    let cols = call
                        .states
                        .iter()
                        .map(|e| e.evaluate_in(data, partition))
                        .collect::<Result<Vec<_>>>()?;
                    state_bytes = cols.iter().fold(state_bytes, |b, c| {
                        b.saturating_add(c.get_array_memory_size())
                    });
                    Some(cols)
                }
                FinalizeItem::Plain(_) => None,
            });
        }
        if reservation.try_grow(state_bytes).is_err() {
            return Ok(Err(state_bytes));
        }
        let ids: Vec<u32> = (0..u32::try_from(rows)
            .map_err(|_| internal("a batch of more than 2^32 rows".to_owned()))?)
            .collect();
        let mut columns = Vec::with_capacity(self.items.len());
        let mut held = state_bytes;
        for (item, cols) in self.items.iter().zip(states) {
            columns.push(match (item, cols) {
                (FinalizeItem::Plain(ProjectItem::Column { index, .. }), _) => data
                    .columns()
                    .get(*index)
                    .map(Arc::clone)
                    .ok_or_else(|| internal(format!("project index {index} out of range")))?,
                (FinalizeItem::Plain(ProjectItem::Expr { expr, .. }), _) => {
                    expr.evaluate_in(data, partition)?
                }
                (FinalizeItem::Finalize(call), Some(cols)) => {
                    let mut acc = call.accumulator()?;
                    acc.resize(rows);
                    // The room of those groups, so that a merge of large sketches allocates none itself.
                    acc.reserve(0);
                    // The groups before the merge fills them, then the merged accumulator, each beside the states
                    // and the columns built so far, and the column it writes.
                    for merge in [false, true] {
                        if merge {
                            acc.merge(&ids, &cols)?;
                        }
                        let output = ids
                            .iter()
                            .map(|&g| acc.output_bound(g))
                            .fold(0, usize::saturating_add);
                        let want = held.saturating_add(acc.size()).saturating_add(output);
                        if want > reservation.size()
                            && reservation.try_grow(want - reservation.size()).is_err()
                        {
                            // Retried whole once the driver holds it all.
                            reservation.shrink(reservation.size());
                            return Ok(Err(want));
                        }
                    }
                    let column = acc.evaluate(&ids)?;
                    held = held.saturating_add(column.get_array_memory_size());
                    column
                }
                (FinalizeItem::Finalize(_), None) => {
                    return Err(internal("a finalisation without its states".to_owned()));
                }
            });
        }
        reservation.shrink(reservation.size());
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let out = RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options)
            .map_err(|e| internal(format!("finalize produced an invalid batch: {e}")))?;
        Ok(Ok(
            Batch::with_weights(out, input.weights().clone())?.with_split(input.split())
        ))
    }
}

impl Operator for FinalizeProject {
    fn keeps_partitioning(&self) -> bool {
        true
    }

    fn name(&self) -> &'static str {
        "Project"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn local_state(&self, ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(Local {
            partition: PartitionState::of(ctx),
            reservation: ctx.consumer().reservation(),
        }))
    }

    fn execute(&self, input: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        if input.num_rows() == 0 {
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        let l = local_mut::<Local>(local, "FinalizeProject")?;
        let partition = l.partition.index(input.split());
        Ok(match self.project(input, partition, &mut l.reservation)? {
            Ok(out) => OperatorOutput::NeedMoreInput(Some(out)),
            Err(bytes) => OperatorOutput::NeedMemory { bytes },
        })
    }
}

#[cfg(test)]
mod tests;
