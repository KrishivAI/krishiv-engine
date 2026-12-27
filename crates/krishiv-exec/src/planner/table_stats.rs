// SPDX-License-Identifier: Apache-2.0
//! The statistics a `compute_table_stats` call collects
//! ([`RowLevelTable::table_stats`](super::RowLevelTable::table_stats)): the table names the
//! snapshot and the columns, the session reads those columns' live rows through an ordinary query,
//! and the table writes and commits the result.

use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::future::BoxFuture;

use super::TableProvider;
use crate::error::Result;

/// One `compute_table_stats` call on a table's snapshot.
pub trait TableStats: Send + fmt::Debug {
    /// The snapshot whose rows are read.
    fn snapshot_id(&self) -> i64;

    /// The rows of [`snapshot_id`](Self::snapshot_id), its deletes applied, under that
    /// snapshot's schema.
    fn rows(&self) -> Arc<dyn TableProvider>;

    /// The columns to read, each as its name parts from the top-level column down, in the order
    /// [`update`](Self::update) expects them.
    fn columns(&self) -> &[Vec<String>];

    /// Adds the rows of `batch`, whose columns are [`columns`](Self::columns).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a column does not hold its declared type.
    fn update(&mut self, batch: &RecordBatch) -> Result<()>;

    /// Writes the statistics file and commits it to the table; its path. Dropped midway, the
    /// file may stay behind without a table naming it.
    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<String>>;
}
