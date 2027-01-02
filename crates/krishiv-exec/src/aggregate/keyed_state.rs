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
//! An aggregation in two steps, a partial one before an exchange and a
//! merging one after it, has two more: [`KeyedGroups`] folds any number of
//! batches into one table and gives its groups' states, and
//! [`KeyedAggregate::combine`] makes one state row per group of the state
//! rows that several such tables gave.
//!
//! State rows are in the layout of [`KeyedAggregate::state_schema`]: the
//! grouping keys, then the state columns of each aggregate. They only grow
//! by insertion; a retracting input needs [`crate::ivm`].

use std::ops::Range;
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

/// The bytes to hold for a table of groups so that, when no more can be had,
/// its groups can still leave it in batches ([`KeyedGroups::room`]).
#[derive(Debug, Clone, Copy)]
pub struct StatesRoom {
    /// How many times the bytes of the table one group may take.
    pub(super) copies: usize,
    /// The bytes one batch aims at. A text or binary value, or a key, of a group that is longer is not in the room: when
    /// memory is full, that group may have to wait for more.
    pub(super) step: usize,
    /// The bytes one group may take beside that.
    pub(super) least: usize,
}

impl StatesRoom {
    /// The bytes of a table of `total` and of one batch given out of it.
    #[must_use]
    pub fn with(self, total: usize) -> usize {
        let batch = (total.saturating_mul(self.copies))
            .saturating_add(total.min(self.step))
            .saturating_add(self.least);
        total.saturating_add(batch)
    }
}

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
        insertions_only(batch)?;
        self.states_of(batch, false, reserve)
    }

    /// One state row per group of the state rows `states`, in first-seen
    /// order: a group may have any number of them, and the earlier row counts
    /// as the earlier input. An aggregation without keys has its one group
    /// even without rows.
    ///
    /// # Errors
    ///
    /// `INTERNAL_ERROR` for rows of another number of columns than the state
    /// schema's; what merging raises (an ANSI overflow, for example).
    pub fn combine(
        &self,
        states: &RecordBatch,
        reserve: Reserve<'_>,
    ) -> Result<Option<RecordBatch>> {
        self.states_of(&self.state_rows(states)?, true, reserve)
    }

    /// `states` as a batch to fold, when it has the columns of state rows.
    fn state_rows(&self, states: &RecordBatch) -> Result<Batch> {
        let (columns, given) = (self.state_schema().fields().len(), states.num_columns());
        if given != columns {
            return Err(internal(format!(
                "state rows of {columns} columns came with {given}"
            )));
        }
        Ok(Batch::new(states.clone()))
    }

    /// An empty table of groups.
    ///
    /// # Errors
    ///
    /// None for an aggregation [`new`](Self::new) took.
    pub fn groups(&self) -> Result<KeyedGroups> {
        Ok(KeyedGroups {
            table: AggTable::new(&self.core, &self.seed)?,
            folded: false,
        })
    }

    /// One state row per group of `batch`, which holds input rows or state
    /// rows.
    fn states_of(
        &self,
        batch: &Batch,
        states: bool,
        reserve: Reserve<'_>,
    ) -> Result<Option<RecordBatch>> {
        let mut table = AggTable::new(&self.core, &self.seed)?;
        if !fold(&mut table, batch, states, reserve)? || !reserve(with_output(&table)) {
            return Ok(None);
        }
        table.state_batch(&ids(0..table.len())?).map(Some)
    }

    /// The states of the groups of `new` after folding `new` onto `stored`:
    /// row `i` of the result is the group of row `i` of `new`. `stored` holds
    /// at most one row per group, in any order, and only groups of `new`.
    ///
    /// # Errors
    ///
    /// As [`combine`](Self::combine).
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
            if !fold(&mut table, &self.state_rows(states)?, true, reserve)? {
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
    /// `INTERNAL_ERROR` as [`combine`](Self::combine); what evaluating raises
    /// (an ANSI overflow of an average, for example).
    pub fn finish(
        &self,
        states: &RecordBatch,
        reserve: Reserve<'_>,
    ) -> Result<Option<RecordBatch>> {
        let mut table = AggTable::new(&self.core, &self.seed)?;
        if !fold(&mut table, &self.state_rows(states)?, true, reserve)?
            || !reserve(with_output(&table))
        {
            return Ok(None);
        }
        table.output_batch(table.last_ids()).map(Some)
    }
}

/// The groups of any number of batches in one table: the partial aggregate of
/// a stream's epoch, each group one running state over all of its rows.
pub struct KeyedGroups {
    table: AggTable,
    /// Whether any row was folded: the one group of an aggregation without
    /// keys is in the table from the start.
    folded: bool,
}

impl std::fmt::Debug for KeyedGroups {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyedGroups")
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

impl KeyedGroups {
    /// Folds the rows of `batch` in; `false` when `reserve`, asked for the
    /// bytes of the table with them, refused and nothing changed.
    ///
    /// # Errors
    ///
    /// As [`KeyedAggregate::partial`]; the table is then of no more use.
    pub fn add(&mut self, batch: &Batch, reserve: Reserve<'_>) -> Result<bool> {
        insertions_only(batch)?;
        if batch.num_rows() == 0 {
            return Ok(true);
        }
        let added = fold(&mut self.table, batch, false, reserve)?;
        self.folded |= added;
        Ok(added)
    }

    /// The number of groups that had a row.
    #[must_use]
    pub fn len(&self) -> usize {
        if self.folded { self.table.len() } else { 0 }
    }

    /// Whether no row was folded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.folded
    }

    /// The bytes the table holds.
    #[must_use]
    pub fn memory_size(&self) -> usize {
        self.table.memory_size()
    }

    /// What to hold beside the groups, as they are now, so that they can leave
    /// in batches of about `step` bytes.
    #[must_use]
    pub fn room(&self, step: usize) -> StatesRoom {
        self.table.states_room(step)
    }

    /// How many groups [`states`](Self::states) gives of `range`, and the
    /// bytes it takes beside the table while it builds them, without building
    /// them: an upper bound for the engine's own functions. An aggregate UDF tells only what
    /// all its groups hold: any of them may have it all, and its state is taken
    /// to need at most two copies of that.
    ///
    /// # Errors
    ///
    /// `INTERNAL_ERROR` for a range past the groups.
    pub fn cut(&self, range: Range<usize>) -> Result<(usize, usize)> {
        let ids = self.cut_ids(range)?;
        Ok((ids.len(), self.table.states_bound(&ids)))
    }

    /// The state rows of the groups at `range`, in first-seen order: all of
    /// them, or the first ones (at least one) when they are large states that
    /// would not fit one batch.
    ///
    /// # Errors
    ///
    /// `INTERNAL_ERROR` for a range past the groups.
    pub fn states(&self, range: Range<usize>) -> Result<RecordBatch> {
        self.table.state_batch(&self.cut_ids(range)?)
    }

    /// The groups at `range` that one batch takes.
    fn cut_ids(&self, range: Range<usize>) -> Result<Vec<u32>> {
        if range.end > self.len() {
            return Err(internal(format!(
                "groups {range:?} of {} were asked for",
                self.len()
            )));
        }
        let mut ids = ids(range)?;
        ids.truncate(self.table.state_prefix(&ids));
        Ok(ids)
    }
}

fn insertions_only(batch: &Batch) -> Result<()> {
    if batch.is_unweighted() {
        return Ok(());
    }
    Err(internal(
        "a keyed aggregate takes insertions only".to_owned(),
    ))
}

/// The ids of the groups at `range`.
fn ids(range: Range<usize>) -> Result<Vec<u32>> {
    let id = |at: usize| {
        u32::try_from(at).map_err(|_| internal("too many groups in one aggregate table".to_owned()))
    };
    Ok((id(range.start)?..id(range.end)?).collect())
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

#[cfg(test)]
#[path = "keyed_state/bytes_tests.rs"]
mod bytes_tests;
