// SPDX-License-Identifier: Apache-2.0
//! One array column: the binary form of the server's arrays, gathered into nested Arrow lists
//! (design 4.1). The bytes are the server's and are not trusted.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, ListArray};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{ArrowError, DataType, Field};

use crate::binary::{ValueError, fixed};
use crate::clock::Clock;
use crate::column::Column;
use crate::types::Decoder;

/// The dimensions a Postgres array can have.
const MAX_DIMENSIONS: usize = 6;

/// The field of a list's values.
fn element(data_type: DataType) -> Arc<Field> {
    Arc::new(Field::new("element", data_type, true))
}

/// The Arrow type of an array of `dimensions` over elements read by `decoder`.
#[must_use]
pub fn arrow_type(decoder: Decoder, ntz: bool, dimensions: usize) -> DataType {
    (0..dimensions.max(1)).fold(decoder.arrow_type(ntz), |inner, _| {
        DataType::List(element(inner))
    })
}

/// The values of one array column, being collected.
///
/// After an error the column may hold part of a value, so the read must stop there.
#[derive(Debug)]
pub struct ArrayColumn {
    decoder: Decoder,
    values: Column,
    /// The elements appended to `values`.
    elements: usize,
    /// The offsets of each dimension's lists, the outermost first.
    offsets: Vec<Vec<i32>>,
    /// Which rows are not NULL.
    valid: Vec<bool>,
}

/// The next four bytes of `field`.
fn word<const N: usize>(field: &mut &[u8]) -> Result<[u8; N], ValueError> {
    let (word, rest) = field.split_at_checked(N).ok_or(ValueError::Malformed)?;
    *field = rest;
    fixed(word)
}

fn length(field: &mut &[u8]) -> Result<usize, ValueError> {
    usize::try_from(i32::from_be_bytes(word(field)?)).map_err(|_| ValueError::Malformed)
}

impl ArrayColumn {
    /// An array column of `dimensions`, at least one, its elements read by `decoder`.
    ///
    /// # Errors
    /// As [`Column::new`], and [`ValueError::Mismatch`] for more dimensions than the server has.
    pub fn new(decoder: Decoder, ntz: bool, dimensions: usize) -> Result<Self, ValueError> {
        let dimensions = dimensions.max(1);
        if dimensions > MAX_DIMENSIONS {
            return Err(ValueError::Mismatch);
        }
        Ok(Self {
            decoder,
            values: Column::new(decoder, ntz)?,
            elements: 0,
            offsets: vec![vec![0]; dimensions],
            valid: Vec::new(),
        })
    }

    /// Appends one field, `None` for NULL.
    ///
    /// # Errors
    /// [`ValueError::Mismatch`] for a value with another number of dimensions than the column, or
    /// one that holds a time of day; otherwise as [`Column::append`].
    pub fn append(&mut self, field: Option<&[u8]>, clock: &Clock<'_>) -> Result<(), ValueError> {
        let Some(mut field) = field else {
            self.close(0, 0)?;
            self.valid.push(false);
            return Ok(());
        };
        let dimensions = length(&mut field)?;
        // The flag for NULLs and the element's type, which the schema already gives.
        word::<8>(&mut field)?;
        if dimensions == 0 {
            self.close(0, 0)?;
        } else if dimensions == self.offsets.len() {
            let mut lengths = Vec::with_capacity(dimensions);
            let mut count: usize = 1;
            for _ in 0..dimensions {
                let size = length(&mut field)?;
                word::<4>(&mut field)?; // The lower bound.
                if size == 0 {
                    return Err(ValueError::Malformed);
                }
                count = count.checked_mul(size).ok_or(ValueError::Malformed)?;
                lengths.push(size);
            }
            // Each element has a length word, so the bytes left bound the count.
            if count > field.len() / 4 {
                return Err(ValueError::Malformed);
            }
            for _ in 0..count {
                self.element(&mut field, clock)?;
            }
            let mut lists = 1;
            for (depth, size) in lengths.into_iter().enumerate() {
                for _ in 0..lists {
                    self.close(depth, size)?;
                }
                lists *= size;
            }
        } else {
            return Err(ValueError::Mismatch);
        }
        if !field.is_empty() {
            return Err(ValueError::Malformed);
        }
        self.valid.push(true);
        Ok(())
    }

    fn element(&mut self, field: &mut &[u8], clock: &Clock<'_>) -> Result<(), ValueError> {
        let size = i32::from_be_bytes(word(field)?);
        let value = if size == -1 {
            None
        } else {
            let size = usize::try_from(size).map_err(|_| ValueError::Malformed)?;
            let (value, rest) = field.split_at_checked(size).ok_or(ValueError::Malformed)?;
            *field = rest;
            Some(value)
        };
        let value = match (self.decoder, value) {
            // Spark cannot read a time inside an array; NULLs it can.
            (Decoder::Time | Decoder::TimeTz, Some(_)) => return Err(ValueError::Mismatch),
            // Spark shows a NULL among `bit(n)` elements as these bytes.
            (Decoder::Bits, None) => {
                self.values.append_bytes(b"NULL")?;
                self.elements += 1;
                return Ok(());
            }
            (_, value) => value,
        };
        self.values.append(value, clock)?;
        self.elements += 1;
        Ok(())
    }

    /// Ends one list of dimension `depth` after `size` more items. At depth 0 this is a row.
    fn close(&mut self, depth: usize, size: usize) -> Result<(), ValueError> {
        let offsets = self.offsets.get_mut(depth).ok_or(ValueError::Malformed)?;
        let last = offsets.last().copied().unwrap_or(0);
        let next = i32::try_from(size)
            .ok()
            .and_then(|size| last.checked_add(size))
            .ok_or(ValueError::OutOfRange)?;
        offsets.push(next);
        Ok(())
    }

    /// The rows appended so far, as a list array; the column is empty afterwards.
    ///
    /// # Errors
    /// [`ArrowError`] when the offsets and values do not make a list.
    pub fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        let mut array = self.values.finish();
        self.elements = 0;
        let valid = std::mem::take(&mut self.valid);
        for (depth, offsets) in self.offsets.iter_mut().enumerate().rev() {
            let offsets = std::mem::replace(offsets, vec![0]);
            let nulls = (depth == 0).then(|| NullBuffer::from(valid.clone()));
            array = Arc::new(ListArray::try_new(
                element(array.data_type().clone()),
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                array,
                nulls,
            )?);
        }
        Ok(array)
    }
}

#[cfg(test)]
#[path = "array_tests.rs"]
mod tests;
