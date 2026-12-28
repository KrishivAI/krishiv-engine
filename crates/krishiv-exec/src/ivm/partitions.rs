// SPDX-License-Identifier: Apache-2.0
//! The state of `RecomputePartitionsOp`: window functions and the ranking join (`NEAREST BY`), annotated
//! `recompute_touched_groups(window_partition)` (0.4 row 3; pure: no state backend, no epochs). A Python
//! function over groups (`grouped_map`) has the same state: its groups are the partitions, and it may return
//! any number of rows for one.
//!
//! A window writes every input row once, with the function's value, and one changed row can move the value of
//! every row of its partition. So the operator keeps each partition's rows and evaluates the partitions a Δ
//! touches again. It is [`RecomputeGroups`](super::recompute::RecomputeGroups) for a node with many output rows
//! per key:
//!
//! - `window_rows` (`WeightedSet` (`super::weighted`)): `norm(p) ‖ RowValue(row)` → weight. The row is the whole
//!   input row, bit-exact (a window passes its input's columns through, `-0.0` included). A NULL partition key is
//!   a partition; no partition columns is one partition, which has no output while it has no rows.
//! - `window_out`: `norm(p) ‖ RowValue(output row)` → weight, the rows last emitted, needed for the retractions.
//!
//! **Order (G4).** `ROWS` frames, `row_number`, `lag` and the like depend on the order of rows the window's own
//! `ORDER BY` ties. The evaluator receives a partition's rows in state-key order and must sort them by the
//! `ORDER BY` with a **stable** sort: ties then stay in the order of the encoded row, a total order over distinct
//! rows, and equal rows are interchangeable. The value is a function of the stored rows alone, never of the order
//! they arrived in. The tie-break is not added to the `ORDER BY` itself: peers (`rank`, `RANGE` frames) are still
//! the rows the query's own keys tie.

use std::collections::BTreeMap;

use arrow_array::ArrayRef;
use krishiv_types::DataType;

use super::recompute::OutputRow;
use super::weighted::{LateRetraction, PreparedDelta, WeightedSet};
use crate::error::{Result, internal};
use crate::rows::norm_key::NormKeyEncoder;

/// One touched partition as the evaluator sees it.
#[derive(Debug)]
pub struct Partition<'a> {
    /// `norm(p)`, the partition's lookup prefix.
    pub norm_key: &'a [u8],
    /// The partition's input rows (`RowValue v1`) with their weights (each > 0), in state-key order. Never
    /// empty.
    pub rows: Vec<(&'a [u8], i64)>,
}

/// `RecomputePartitionsOp`'s state: the partitions' rows and the rows last emitted for them.
#[derive(Debug)]
pub struct RecomputePartitions {
    encoder: NormKeyEncoder,
    rows: WeightedSet,
    out: WeightedSet,
}

impl RecomputePartitions {
    /// The state of operator `operator_id` partitioned by `partition_types` (none for one partition): state
    /// names `window_rows.k1` and `window_out.k1`, with `.c1` when a partition string is collated.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a type that is never a partition key.
    pub fn new(operator_id: u32, partition_types: &[DataType]) -> Result<Self> {
        let encoder = NormKeyEncoder::new(partition_types)?;
        Ok(Self {
            rows: WeightedSet::new(operator_id, encoder.state_name("window_rows")),
            out: WeightedSet::new(operator_id, encoder.state_name("window_out")),
            encoder,
        })
    }

    /// The name of the state holding the partitions' rows.
    #[must_use]
    pub fn rows_state_name(&self) -> &str {
        self.rows.state_name()
    }

    /// The name of the state holding the emitted rows.
    #[must_use]
    pub fn out_state_name(&self) -> &str {
        self.out.state_name()
    }

    /// The stored input rows: (`norm(p)` ‖ `RowValue(row)`, weight), in key order.
    pub fn rows(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.rows.entries()
    }

    /// The emitted rows: (`norm(p)` ‖ `RowValue(output row)`, weight), in key order.
    pub fn out(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.out.entries()
    }

    /// Consolidates a Δ batch (`partition` the partition-key columns, `columns` every column of the input row,
    /// one weight per row) and checks it against the stored rows (check before emit).
    ///
    /// # Errors
    /// `KRISHIV_IVM_LATE_RETRACTION` under `error` and `full_refresh` when a row's weight would go below zero;
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` when a weight leaves `i64`; `KRISHIV_IVM_STATE_KEY_TOO_LARGE` for a state key
    /// past the cap; `INTERNAL_ERROR` when the columns do not match the partition types or the weights, or a row
    /// type has no `RowValue` encoding. The state is unchanged on every error.
    pub fn prepare(
        &self,
        partition: &[ArrayRef],
        columns: &[ArrayRef],
        weights: &[i64],
        policy: LateRetraction,
    ) -> Result<PreparedDelta> {
        let num_rows = weights.len();
        if partition.len() != self.encoder.types().len()
            || partition.iter().chain(columns).any(|c| c.len() != num_rows)
        {
            return Err(internal(format!(
                "recompute partitions {}: {} partition columns and rows of other lengths than {num_rows} weights",
                self.rows.state_name(),
                partition.len()
            )));
        }
        let norm = self.encoder.encode(partition, num_rows)?;
        let mut delta = PreparedDelta::default();
        for (row, (key, &weight)) in norm.into_iter().zip(weights).enumerate() {
            self.rows.add(&mut delta, key, columns, row, weight)?;
        }
        self.rows.check(&mut delta, policy)?;
        Ok(delta)
    }

    /// Integrates a prepared Δ, evaluates every partition it touches with `eval` (which returns the partition's
    /// output rows as `RowValue v1` with their weights, equal rows in any number of entries) and returns the
    /// output changes: partitions in key order, and in each the rows whose weight changed, in row order. Rows
    /// the Δ did not move emit nothing. A partition whose rows are gone retracts its output and is not evaluated.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a Δ prepared against another state or an evaluator's weight below one;
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` and `KRISHIV_IVM_STATE_KEY_TOO_LARGE` for an output row; an error of
    /// `eval`. The input rows are then left integrated (the epoch is aborted and its state discarded); the
    /// emitted rows change only after every evaluation succeeded.
    pub fn apply(
        &mut self,
        delta: &PreparedDelta,
        mut eval: impl FnMut(&Partition<'_>) -> Result<Vec<(Vec<u8>, i64)>>,
    ) -> Result<Vec<OutputRow>> {
        self.rows.integrate(delta)?;
        let mut touched: Vec<&[u8]> = Vec::new();
        for (norm_key, _, _) in delta.rows() {
            if touched.last() != Some(&norm_key) {
                touched.push(norm_key);
            }
        }
        let mut changes = PreparedDelta::default();
        for norm_key in touched {
            let rows: Vec<(&[u8], i64)> = self.rows.probe(norm_key).collect();
            let mut next: BTreeMap<Vec<u8>, i64> = BTreeMap::new();
            if !rows.is_empty() {
                for (row, weight) in eval(&Partition { norm_key, rows })? {
                    if weight < 1 {
                        return Err(internal(format!(
                            "recompute partitions {}: an output row of weight {weight}",
                            self.out.state_name()
                        )));
                    }
                    let entry = next.entry(row).or_insert(0);
                    *entry = entry
                        .checked_add(weight)
                        .ok_or_else(|| self.out.weight_overflow())?;
                }
            }
            for (row, old) in self.out.probe(norm_key) {
                // Both weights are positive, so the difference stays in `i64`.
                *next.entry(row.to_vec()).or_insert(0) -= old;
            }
            for (row, weight) in next {
                self.out
                    .add_encoded(&mut changes, norm_key.to_vec(), &row, weight)?;
            }
        }
        self.out.integrate(&changes)?;
        Ok(changes
            .rows()
            .map(|(_, row, weight)| OutputRow {
                row: row.to_vec(),
                weight,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests;
