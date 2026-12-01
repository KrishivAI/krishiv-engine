// SPDX-License-Identifier: Apache-2.0
//! A grouped aggregate's output filter (`krishiv.exec.agg.outputFilter`):
//! a deterministic `HAVING` over the aggregate's values only, evaluated on
//! each output batch's values before the keys are decoded, so only the
//! groups that pass are decoded and handed on (TPC-H q18: 6,398 of 150M
//! groups). The plan's `Filter` above still runs, so a path that skips this
//! one (or a batch it lets through whole) gives the same rows; the
//! predicate sees the rows the `Filter` would see, so raises the same
//! errors (design `P3-A-aggregation` §3d).
//!
//! The same place tests a top-N's bound ([`OutputBound`],
//! `krishiv.exec.agg.topNBound`): groups whose value cannot be among the
//! rows an `ORDER BY … LIMIT` above keeps are dropped before their keys are
//! decoded (`operators/sort/bound.rs` has the argument); groups that tie
//! its first key are tested on the integer group keys that follow, read in
//! place (C5b).

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch};
use arrow_buffer::BooleanBuffer;
use arrow_schema::SchemaRef;
use arrow_select::filter::{filter, prep_null_mask_filter};

use super::HashAggregate;
use super::table::{AggCore, batch};
use crate::error::{Result, internal};
use crate::operators::Predicate;
use crate::operators::TopBound;

/// The predicate and the value columns it reads.
#[derive(Debug)]
pub(crate) struct OutputFilter {
    /// Compiled over `schema`: the aggregate output columns `columns`.
    predicate: Arc<dyn Predicate>,
    /// Output column indexes (each past the keys), in `schema`'s order.
    columns: Vec<usize>,
    schema: SchemaRef,
}

impl OutputFilter {
    pub(crate) fn new(
        predicate: Arc<dyn Predicate>,
        columns: Vec<usize>,
        schema: SchemaRef,
    ) -> Self {
        Self {
            predicate,
            columns,
            schema,
        }
    }

    /// The rows of `values` (the value columns, after `keys` key columns,
    /// of `rows` groups) that pass; `None` when every row passes.
    fn keep(&self, values: &[ArrayRef], keys: usize, rows: usize) -> Result<Option<BooleanArray>> {
        let cols = self
            .columns
            .iter()
            .map(|&c| {
                c.checked_sub(keys)
                    .and_then(|v| values.get(v))
                    .cloned()
                    .ok_or_else(|| internal(format!("output filter column {c} is not a value")))
            })
            .collect::<Result<Vec<_>>>()?;
        let mask = self.predicate.evaluate(&batch(&self.schema, cols, rows)?)?;
        let mask = if mask.null_count() > 0 {
            prep_null_mask_filter(&mask)
        } else {
            mask
        };
        Ok((mask.true_count() < rows).then_some(mask))
    }
}

/// The bound of the top-N above on one 64-bit integer value column, and
/// on the integer group keys that follow it in the `ORDER BY` (C5b).
#[derive(Debug)]
pub(crate) struct OutputBound {
    /// The output column (past the keys) the top-N sorts by first.
    column: usize,
    /// The group keys the top-N sorts by next, in order: tail key `k` of
    /// the bound is group key `tail[k]`.
    tail: Vec<usize>,
    bound: Arc<TopBound>,
}

/// Reads group key `key` of group `id` as an integer without decoding it
/// (`None`: a NULL, or a key the table cannot read so).
pub(crate) type TailKey<'a> = &'a dyn Fn(u32, usize) -> Option<i64>;

impl OutputBound {
    #[cfg(test)]
    pub(crate) fn new(column: usize, bound: Arc<TopBound>) -> Self {
        Self::with_tail(column, Vec::new(), bound)
    }

    /// A bound whose ties on the first key are tested on group keys `tail`.
    pub(crate) fn with_tail(column: usize, tail: Vec<usize>, bound: Arc<TopBound>) -> Self {
        Self {
            column,
            tail,
            bound,
        }
    }

    /// The groups `ids` with values `values` that may still be in the
    /// top-N: those not strictly worse than the bound, nor tying it with a
    /// tail (read by `tail_key`) strictly after its tail, and nulls. `None`
    /// when every group may.
    fn keep(
        &self,
        values: &[ArrayRef],
        keys: usize,
        ids: &[u32],
        tail_key: TailKey<'_>,
    ) -> Result<Option<BooleanArray>> {
        let column = self
            .column
            .checked_sub(keys)
            .and_then(|v| values.get(v))
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| {
                internal(format!(
                    "top-N bound column {} is not a 64-bit integer value",
                    self.column
                ))
            })?;
        // Until an offer tightens the bound every row passes: no mask.
        let Some(test) = self.bound.test() else {
            return Ok(None);
        };
        let values = column.values();
        let valid = |i: usize| column.nulls().is_none_or(|n| n.is_valid(i));
        let kept = if test.has_tail() && !self.tail.is_empty() {
            BooleanBuffer::collect_bool(values.len(), |i| {
                !valid(i)
                    || test.keeps(values[i], |k| {
                        let id = *ids.get(i)?;
                        tail_key(id, *self.tail.get(k)?)
                    })
            })
        } else {
            match column.nulls() {
                None => BooleanBuffer::collect_bool(values.len(), |i| test.pass(values[i])),
                Some(_) => {
                    BooleanBuffer::collect_bool(values.len(), |i| !valid(i) || test.pass(values[i]))
                }
            }
        };
        Ok((kept.count_set_bits() < ids.len()).then(|| BooleanArray::new(kept, None)))
    }
}

/// The groups both masks keep (`None`: all of them); neither has nulls.
fn both(a: Option<BooleanArray>, b: Option<BooleanArray>) -> Option<BooleanArray> {
    match (a, b) {
        (Some(a), Some(b)) => Some(BooleanArray::new(a.values() & b.values(), None)),
        (a, b) => a.or(b),
    }
}

/// The output batch of groups `ids` whose values are `values`: under an
/// output filter or a top-N bound only the groups that pass, their keys
/// decoded by `keys`; a bound's tie test reads keys with `tail_key`.
pub(crate) fn output_rows(
    core: &AggCore,
    ids: &[u32],
    values: Vec<ArrayRef>,
    keys: impl FnOnce(&[u32]) -> Result<Vec<ArrayRef>>,
    tail_key: TailKey<'_>,
) -> Result<RecordBatch> {
    let n = core.keys();
    let having = match &core.output_filter {
        Some(f) => f.keep(&values, n, ids.len())?,
        None => None,
    };
    let bound = match &core.output_bound {
        Some(b) => b.keep(&values, n, ids, tail_key)?,
        None => None,
    };
    if let Some(mask) = both(having, bound) {
        let kept: Vec<u32> = ids
            .iter()
            .zip(mask.values().iter())
            .filter_map(|(&id, pass)| pass.then_some(id))
            .collect();
        let mut cols = keys(&kept)?;
        for v in &values {
            cols.push(filter(v, &mask).map_err(|e| internal(e.to_string()))?);
        }
        return batch(&core.output_schema, cols, kept.len());
    }
    let mut cols = keys(ids)?;
    cols.extend(values);
    batch(&core.output_schema, cols, ids.len())
}

impl HashAggregate {
    /// `agg` evaluating `filter` on its output's values first (see the
    /// module docs); unchanged when `agg` is already shared.
    pub(crate) fn with_output_filter(mut agg: Arc<Self>, filter: OutputFilter) -> Arc<Self> {
        if let Some(core) = Arc::get_mut(&mut agg).and_then(|a| Arc::get_mut(&mut a.core)) {
            core.output_filter = Some(filter);
        }
        agg
    }

    /// `agg` testing the top-N bound `bound` on its output's values first
    /// (see the module docs); unchanged when `agg` is already shared.
    pub(crate) fn with_output_bound(mut agg: Arc<Self>, bound: OutputBound) -> Arc<Self> {
        if let Some(core) = Arc::get_mut(&mut agg).and_then(|a| Arc::get_mut(&mut a.core)) {
            core.output_bound = Some(bound);
        }
        agg
    }
}
