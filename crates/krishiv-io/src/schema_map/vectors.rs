// SPDX-License-Identifier: Apache-2.0

//! Vector columns (Arrow's `FixedSizeList`) of a file: read as vectors with the table's element
//! field, or as the plain list a table declares.

use std::sync::Arc;

use arrow_array::{Array as _, ArrayRef, FixedSizeListArray, UInt32Array, cast::AsArray as _};
use arrow_buffer::OffsetBuffer;
use arrow_schema::FieldRef;

use super::{Conv, arrow_internal, convert};
use crate::error::{Result, internal};

/// Vectors of `n` values each, as vectors whose elements are `field`.
pub(super) fn convert_vectors(
    array: &ArrayRef,
    elem: &Conv,
    field: &FieldRef,
    n: i32,
) -> Result<ArrayRef> {
    let vectors = array
        .as_fixed_size_list_opt()
        .filter(|v| v.value_length() == n)
        .ok_or_else(|| internal("vector conversion of other than such vectors"))?;
    let values = convert(vectors.values(), elem, field.data_type())?;
    let nulls = vectors.nulls().cloned();
    Ok(Arc::new(
        FixedSizeListArray::try_new(Arc::clone(field), n, values, nulls).map_err(arrow_internal)?,
    ))
}

/// The offsets and values of the plain list a vector column reads as: `0, N, 2N, ..` over the values, which are
/// shared when no row is null; a null row is an empty slot, so the values of the other rows are gathered.
pub(super) fn as_list_parts(vectors: &FixedSizeListArray) -> Result<(OffsetBuffer<i32>, ArrayRef)> {
    let n = usize::try_from(vectors.value_length())
        .map_err(|_| internal("a negative vector length"))?;
    let rows = vectors.len();
    let too_long = || internal("vectors too long for list offsets");
    let total = rows.checked_mul(n).ok_or_else(too_long)?;
    i32::try_from(total).map_err(|_| too_long())?;
    if vectors.null_count() == 0 {
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(n, rows));
        return Ok((offsets, Arc::clone(vectors.values())));
    }
    let mut take = Vec::with_capacity(total);
    let mut lengths = Vec::with_capacity(rows);
    for row in 0..rows {
        if vectors.is_valid(row) {
            let start = u32::try_from(row * n).map_err(|_| too_long())?;
            take.extend(start..start + u32::try_from(n).map_err(|_| too_long())?);
            lengths.push(n);
        } else {
            lengths.push(0);
        }
    }
    let values =
        arrow_select::take::take(vectors.values().as_ref(), &UInt32Array::from(take), None)
            .map_err(arrow_internal)?;
    Ok((OffsetBuffer::from_lengths(lengths), values))
}
