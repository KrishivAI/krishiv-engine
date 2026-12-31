// SPDX-License-Identifier: Apache-2.0
//! The sum of a view's rows that its refreshes keep (review finding F48): how many rows the view's table must hold and
//! the sum of their hashes. A refresh adds the rows it appends and subtracts those it deletes, so keeping the sum
//! costs as much as the change. A table with another sum was changed by something else, or a refresh wrote the wrong
//! rows; that is found by reading the table alone, without running the view's query.
//!
//! It says nothing about whether the changes were the right ones: the drift check, which runs the query, does.

use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use krishiv_common::error::KrishivError;
use krishiv_exec::mv_table::{KeyEncoder, MvDelta};
use krishiv_types::batch::Batch;
use twox_hash::XxHash3_128;

/// The version of the hashed bytes, which are those of [`KeyEncoder`]. A change of them needs a new one: a kept sum
/// of another version is not comparable, and is taken anew from the table's rows.
const VERSION: u32 = 1;

/// The sum over a bag of rows: the same in any order, and of a change the difference it makes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::mv) struct RowSum {
    /// Below 0 when more rows were deleted than there were, which no table's sum equals.
    rows: i64,
    hashes: u128,
}

impl RowSum {
    /// Of `rows` rows whose hashes, of their [`KeyEncoder`] bytes, add up to `hashes`.
    pub(in crate::mv) fn of(rows: u64, hashes: u128) -> Self {
        Self {
            rows: rows.cast_signed(),
            hashes,
        }
    }

    /// Reads the form [`fmt::Display`] writes. `None` when it is of another version or damaged: the sum is unknown.
    pub(in crate::mv) fn parse(text: &str) -> Option<Self> {
        let mut parts = text.split(':');
        let (version, rows, hashes) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() || version.parse() != Ok(VERSION) || hashes.len() != 32 {
            return None;
        }
        Some(Self {
            rows: rows.parse().ok()?,
            hashes: u128::from_str_radix(hashes, 16).ok()?,
        })
    }

    /// How many rows.
    pub(in crate::mv) fn rows(self) -> i64 {
        self.rows
    }

    fn add(&mut self, key: &[u8]) {
        self.rows = self.rows.wrapping_add(1);
        self.hashes = self.hashes.wrapping_add(XxHash3_128::oneshot(key));
    }

    fn subtract(&mut self, key: &[u8]) {
        self.rows = self.rows.wrapping_sub(1);
        self.hashes = self.hashes.wrapping_sub(XxHash3_128::oneshot(key));
    }
}

impl fmt::Display for RowSum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{VERSION}:{}:{:032x}", self.rows, self.hashes)
    }
}

/// Sums rows of a view's table. All of them have the table's column types.
#[derive(Debug)]
pub(in crate::mv) struct RowSummer {
    /// Of every column, whatever the view's key is: a changed value under an unchanged key is another row.
    encoder: KeyEncoder,
}

impl RowSummer {
    /// For a table with the columns of `schema`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a column type that has no row bytes.
    pub(in crate::mv) fn new(schema: &SchemaRef) -> Result<Self, KrishivError> {
        let empty = Batch::new(RecordBatch::new_empty(Arc::clone(schema)));
        let encoder = MvDelta::new("the view", None, vec![empty])?.encoder()?;
        Ok(Self { encoder })
    }

    /// Adds the rows of `batch`: of the table when it is read, or of a full refresh when it is written.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the columns are not of the table's types.
    pub(in crate::mv) fn add(
        &self,
        sum: &mut RowSum,
        batch: &RecordBatch,
    ) -> Result<(), KrishivError> {
        for key in self.encoder.encode_batch(batch)? {
            sum.add(&key);
        }
        Ok(())
    }

    /// The sum of the table after `delta` is committed to one with the sum `before`.
    ///
    /// # Errors
    /// As [`Self::add`].
    pub(in crate::mv) fn after(
        &self,
        before: RowSum,
        delta: &MvDelta,
    ) -> Result<RowSum, KrishivError> {
        let mut sum = before;
        for batch in delta.retractions() {
            for key in self.encoder.encode_batch(batch)? {
                sum.subtract(&key);
            }
        }
        // `MvDelta::fresh` is a part of these.
        for batch in delta.inserts() {
            self.add(&mut sum, batch)?;
        }
        Ok(sum)
    }
}

#[cfg(test)]
mod tests;
