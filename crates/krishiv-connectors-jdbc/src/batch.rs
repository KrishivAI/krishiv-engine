// SPDX-License-Identifier: Apache-2.0
//! The rows of a `COPY` gathered into record batches (design 3). A batch ends at a row count or a
//! byte limit. Charging the bytes to the query is the caller's.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{ArrowError, DataType, SchemaRef};

use crate::array::ArrayColumn;
use crate::binary::ValueError;
use crate::clock::Clock;
use crate::column::Column;
use crate::copy::Row;
use crate::types::Decoder;

/// What a value takes in a builder beyond its bytes on the wire, at most for the fixed widths.
const VALUE_OVERHEAD: usize = 16;

/// What an array's bytes on the wire can grow to: a NULL element takes four there, and its slot
/// in a builder up to sixteen.
const ARRAY_GROWTH: usize = 4;
/// `bit(n)` arrives eight bits to a byte and is held as one byte for each bit.
const BITS_UNPACKED: usize = 8;

/// How one column's fields are read.
#[derive(Debug, Clone, Copy)]
pub struct ReadAs {
    /// The decoder of the value, or of an array's elements.
    pub decoder: Decoder,
    /// The dimensions of an array column; 0 for a column that is not an array.
    pub dimensions: usize,
}

/// Whether a column of `data_type`, or its elements, holds wall times without a zone.
fn is_ntz(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(_, zone) => zone.is_none(),
        DataType::List(element) => is_ntz(element.data_type()),
        _ => false,
    }
}

#[derive(Debug)]
enum Builder {
    Value(Column),
    Array(ArrayColumn),
}

impl Builder {
    fn append(&mut self, field: Option<&[u8]>, clock: &Clock<'_>) -> Result<(), ValueError> {
        match self {
            Self::Value(column) => column.append(field, clock),
            Self::Array(column) => column.append(field, clock),
        }
    }

    fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        match self {
            Self::Value(column) => Ok(column.finish()),
            Self::Array(column) => column.finish(),
        }
    }
}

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
    columns: Vec<Builder>,
    /// For each column, the bytes held for one byte of its field.
    unpacked: Vec<usize>,
    max_rows: usize,
    max_bytes: usize,
    rows: usize,
    bytes: usize,
}

impl Batches {
    /// Batches of `schema`, its columns read as `columns` says, in order. A column whose schema
    /// type is a timestamp without a zone is read as `TIMESTAMP_NTZ`. A schema without columns, as
    /// for a count, takes rows of any width.
    ///
    /// # Errors
    /// [`BatchError`] when there is not one [`ReadAs`] for each column of the schema.
    pub fn new(
        schema: SchemaRef,
        columns: &[ReadAs],
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<Self, BatchError> {
        if columns.len() != schema.fields().len() {
            return Err(BatchError::Width {
                expected: schema.fields().len(),
                found: columns.len(),
            });
        }
        let unpacked = columns
            .iter()
            .map(|read| match read.decoder {
                Decoder::Bits => BITS_UNPACKED,
                _ => 1,
            })
            .collect();
        let columns = columns
            .iter()
            .zip(schema.fields())
            .enumerate()
            .map(|(column, (read, field))| {
                let ntz = is_ntz(field.data_type());
                match read.dimensions {
                    0 => Column::new(read.decoder, ntz).map(Builder::Value),
                    dimensions => {
                        ArrayColumn::new(read.decoder, ntz, dimensions).map(Builder::Array)
                    }
                }
                .map_err(|source| BatchError::Value { column, source })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            schema,
            columns,
            unpacked,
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
        let columns = self.columns.iter_mut().zip(&self.unpacked);
        for (column, (values, unpacked)) in columns.enumerate() {
            let field = row.field(column);
            values
                .append(field, clock)
                .map_err(|source| BatchError::Value { column, source })?;
            let growth = match values {
                Builder::Value(_) => 1,
                Builder::Array(_) => ARRAY_GROWTH,
            };
            self.bytes = self
                .bytes
                .saturating_add(
                    field
                        .map_or(0, <[u8]>::len)
                        .saturating_mul(growth * unpacked),
                )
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
        let columns = self
            .columns
            .iter_mut()
            .map(Builder::finish)
            .collect::<Result<_, _>>()?;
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
