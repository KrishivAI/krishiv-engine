// SPDX-License-Identifier: Apache-2.0
//! The batch aggregate as three pure steps over partial-state rows, for a
//! caller that keeps the state of each group elsewhere (a streaming
//! aggregation keeps it in a keyed state store).
//!
//! The steps are Spark's own for a streaming aggregation: fold a batch into
//! one state row per group ([`KeyedAggregate::partial`]), merge it after the
//! stored one ([`KeyedAggregate::merge`]) and evaluate
//! ([`KeyedAggregate::finish`]). They use the accumulators of the batch
//! aggregate, so every aggregate function works and gives the batch result,
//! order-dependent functions and float sums included: a stored state is
//! always the earlier input.
//!
//! State rows are in the layout of [`KeyedAggregate::state_schema`]: the
//! grouping keys, then the state columns of each aggregate. They only grow
//! by insertion; a retracting input needs [`crate::ivm`].

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use krishiv_types::batch::Batch;

use super::table::{AggCore, AggTable};
use super::{AggregateOutput, AggregateSpec};
use crate::error::{Result, internal};
use crate::hash::HashSeed;

/// Asked for the bytes a step holds in total before it takes them; `false`
/// refuses, and the step returns `None` with nothing changed.
pub type Reserve<'a> = &'a mut dyn FnMut(usize) -> bool;

/// An aggregation whose groups live outside it; see the module docs.
#[derive(Debug)]
pub struct KeyedAggregate {
    core: Arc<AggCore>,
    seed: HashSeed,
}

impl KeyedAggregate {
    /// The steps of `spec`, whose output must be final values.
    ///
    /// # Errors
    ///
    /// `INTERNAL_ERROR` for a partial output or a key out of range; an
    /// unsupported key or aggregate is refused as the batch operator does.
    pub fn new(spec: AggregateSpec) -> Result<Self> {
        if spec.output != AggregateOutput::Final {
            return Err(internal(
                "a keyed aggregate evaluates final values".to_owned(),
            ));
        }
        Ok(Self {
            core: Arc::new(AggCore::new(spec)?),
            seed: HashSeed::new(None),
        })
    }

    /// The schema of state rows: grouping keys, then states.
    #[must_use]
    pub fn state_schema(&self) -> &SchemaRef {
        &self.core.state_schema
    }

    /// The schema of [`finish`](Self::finish)ed rows: grouping keys, then
    /// values.
    #[must_use]
    pub fn output_schema(&self) -> &SchemaRef {
        &self.core.output_schema
    }

    /// The number of grouping keys, the first columns of both schemas.
    #[must_use]
    pub fn keys(&self) -> usize {
        self.core.keys()
    }

    /// One state row per group of `batch`, in first-seen order. An
    /// aggregation without keys has its one group even in an empty batch.
    ///
    /// # Errors
    ///
    /// `INTERNAL_ERROR` for a batch with weights; what the aggregates raise
    /// over the rows (an ANSI overflow, for example).
    pub fn partial(&self, batch: &Batch, reserve: Reserve<'_>) -> Result<Option<RecordBatch>> {
        if !batch.is_unweighted() {
            return Err(internal(
                "a keyed aggregate takes insertions only".to_owned(),
            ));
        }
        let mut table = AggTable::new(&self.core, &self.seed)?;
        if !fold(&mut table, batch, false, reserve)? {
            return Ok(None);
        }
        let ids: Vec<u32> = (0..u32::try_from(table.len())
            .map_err(|_| internal("too many groups in one batch".to_owned()))?)
            .collect();
        if !reserve(with_output(&table)) {
            return Ok(None);
        }
        table.state_batch(&ids).map(Some)
    }

    /// The states of the groups of `new` after folding `new` onto `stored`:
    /// row `i` of the result is the group of row `i` of `new`. `stored` holds
    /// at most one row per group, in any order, and only groups of `new`.
    ///
    /// # Errors
    ///
    /// What merging raises (an ANSI overflow, for example).
    pub fn merge(
        &self,
        stored: &RecordBatch,
        new: &RecordBatch,
        reserve: Reserve<'_>,
    ) -> Result<Option<RecordBatch>> {
        let mut table = AggTable::new(&self.core, &self.seed)?;
        // Stored first: `first`, `collect_list` and float sums see the
        // groups' rows in arrival order.
        for states in [stored, new] {
            if !fold(&mut table, &Batch::new(states.clone()), true, reserve)? {
                return Ok(None);
            }
        }
        if !reserve(with_output(&table)) {
            return Ok(None);
        }
        table.state_batch(table.last_ids()).map(Some)
    }

    /// The output rows of `states`, one per row and in its order. `states`
    /// holds at most one row per group.
    ///
    /// # Errors
    ///
    /// What evaluating raises (an ANSI overflow of an average, for example).
    pub fn finish(
        &self,
        states: &RecordBatch,
        reserve: Reserve<'_>,
    ) -> Result<Option<RecordBatch>> {
        let mut table = AggTable::new(&self.core, &self.seed)?;
        if !fold(&mut table, &Batch::new(states.clone()), true, reserve)?
            || !reserve(with_output(&table))
        {
            return Ok(None);
        }
        table.output_batch(table.last_ids()).map(Some)
    }
}

/// Folds `batch` into `table`; `false` when `reserve` refuses its bytes.
fn fold(table: &mut AggTable, batch: &Batch, states: bool, reserve: Reserve<'_>) -> Result<bool> {
    let prepared = table.prepare(batch, states)?;
    if !reserve(table.projected(&prepared)) {
        return Ok(false);
    }
    table.apply(&prepared)?;
    Ok(true)
}

/// The bytes of `table` and of one row per group copied out of it.
fn with_output(table: &AggTable) -> usize {
    table.memory_size().saturating_mul(2)
}

#[cfg(test)]
#[path = "keyed_state/tests.rs"]
mod tests;
