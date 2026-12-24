// SPDX-License-Identifier: Apache-2.0
//! The rows of a `COPY` gathered into record batches (design 3). A batch ends at a row count or a
//! byte limit. Charging the bytes to the query is the caller's.

use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{ArrowError, SchemaRef};

use crate::binary::ValueError;
use crate::clock::Clock;
use crate::column::Column;
use crate::copy::Row;
use crate::types::Decoder;

/// What a value takes in a builder beyond its bytes on the wire, at most for the fixed widths.
const VALUE_OVERHEAD: usize = 16;

/// Why a row or a batch could not be built. No variant holds a value.
#[derive(Debug, thiserror::Error)]
pub enum BatchError {
    /// A field is not a value the column can hold.
    #[error("column {column}: {source}")]
    Value {
        /// The column's index.
        column: usize,
        /// What is wrong with the value.
        source: ValueError,
    },
    /// The row has fewer or more fields than the schema has columns.
    #[error("a row has {found} fields where {expected} were asked for")]
    Width {
        /// The columns of the schema.
        expected: usize,
        /// The fields of the row.
        found: usize,
    },
    /// The columns do not make a batch of the schema.
    #[error(transparent)]
    Arrow(#[from] ArrowError),
}

/// The batch being built.
///
/// After an error the columns may differ in length, so the read must stop there.
#[derive(Debug)]
pub struct Batches {
    schema: SchemaRef,
    columns: Vec<Column>,
    max_rows: usize,
    max_bytes: usize,
    rows: usize,
    bytes: usize,
}

impl Batches {
    /// Batches of `schema`, its columns read by `decoders` in order; `ntz` as in
    /// [`Decoder::arrow_type`]. A schema without columns, as for a count, takes rows of any width.
    ///
    /// # Errors
    /// [`BatchError`] when there is not one decoder for each column of the schema.
    pub fn new(
        schema: SchemaRef,
        decoders: &[Decoder],
        ntz: bool,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<Self, BatchError> {
        if decoders.len() != schema.fields().len() {
            return Err(BatchError::Width {
                expected: schema.fields().len(),
                found: decoders.len(),
            });
        }
        let columns = decoders
            .iter()
            .enumerate()
            .map(|(column, decoder)| {
                Column::new(*decoder, ntz).map_err(|source| BatchError::Value { column, source })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            schema,
            columns,
            max_rows,
            max_bytes,
            rows: 0,
            bytes: 0,
        })
    }

    /// The bytes held by the batch being built, estimated.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Appends one row and returns the batch it completed, if it completed one.
    ///
    /// # Errors
    /// [`BatchError`] for a row that does not fit the columns.
    pub fn push(
        &mut self,
        row: &Row<'_>,
        clock: &Clock<'_>,
    ) -> Result<Option<RecordBatch>, BatchError> {
        if !self.columns.is_empty() && row.len() != self.columns.len() {
            return Err(BatchError::Width {
                expected: self.columns.len(),
                found: row.len(),
            });
        }
        for (column, values) in self.columns.iter_mut().enumerate() {
            let field = row.field(column);
            values
                .append(field, clock)
                .map_err(|source| BatchError::Value { column, source })?;
            self.bytes = self
                .bytes
                .saturating_add(field.map_or(0, <[u8]>::len))
                .saturating_add(VALUE_OVERHEAD);
        }
        self.rows += 1;
        if self.rows >= self.max_rows || self.bytes >= self.max_bytes {
            self.take().map(Some)
        } else {
            Ok(None)
        }
    }

    /// The rows left over at the end of the stream, if there are any.
    ///
    /// # Errors
    /// [`BatchError`] when the columns do not make a batch of the schema.
    pub fn finish(&mut self) -> Result<Option<RecordBatch>, BatchError> {
        if self.rows == 0 {
            Ok(None)
        } else {
            self.take().map(Some)
        }
    }

    fn take(&mut self) -> Result<RecordBatch, BatchError> {
        let columns = self.columns.iter_mut().map(Column::finish).collect();
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        self.rows = 0;
        self.bytes = 0;
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &options,
        )?)
    }
}

#[cfg(test)]
#[path = "batch_tests.rs"]
mod tests;
