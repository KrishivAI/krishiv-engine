// SPDX-License-Identifier: Apache-2.0
//! The type changes [`FieldMapping::ByNameChangedTypes`](crate::FieldMapping::ByNameChangedTypes) reads: what
//! Apache Hudi's reader casts when a later write changed a column's type (recorded with Hudi 1.2.1 on Spark 4.1.0).
//!
//! Numbers become text as Java prints them, whole numbers become `float` or `double` rounded to the nearest, and a
//! `float` becomes the `double` with the same digits (`0.1`, not `0.10000000149011612`).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, LargeStringArray, StringArray, StringViewArray};
use arrow_schema::DataType;
use krishiv_kernels::text::{java_double_string, java_float_string32, java_parse_double};

use crate::error::{Result, internal};

/// Whether a file column of type `file` is read as `table` by [`cast`].
pub(crate) fn reads(file: &DataType, table: &DataType) -> bool {
    use DataType as D;
    match (file, table) {
        (
            D::Int8 | D::Int16 | D::Int32 | D::Int64 | D::Float32 | D::Float64,
            D::Utf8 | D::LargeUtf8 | D::Utf8View,
        )
        | (D::Int8 | D::Int16 | D::Int32 | D::Int64, D::Float32)
        | (D::Int64 | D::Float32, D::Float64) => true,
        _ => false,
    }
}

/// `array` as `target`, for a pair of types that [`reads`] accepts.
pub(crate) fn cast(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    use DataType as D;
    let from = array.data_type();
    match (from, target) {
        (_, D::Utf8 | D::LargeUtf8 | D::Utf8View) => {
            let text = text(array)?;
            Ok(match target {
                D::Utf8 => Arc::new(StringArray::from(text)),
                D::LargeUtf8 => Arc::new(LargeStringArray::from(text)),
                _ => Arc::new(StringViewArray::from_iter(text)),
            })
        }
        (D::Int8 | D::Int16 | D::Int32 | D::Int64, D::Float32) => {
            let wide = longs(array)?;
            #[expect(
                clippy::cast_precision_loss,
                reason = "rounds to the nearest, as Java does"
            )]
            let out = wide
                .as_primitive::<Int64Type>()
                .unary::<_, Float32Type>(|v| v as f32);
            Ok(Arc::new(out))
        }
        (D::Int64, D::Float64) => {
            #[expect(
                clippy::cast_precision_loss,
                reason = "rounds to the nearest, as Java does"
            )]
            let out = array
                .as_primitive::<Int64Type>()
                .unary::<_, Float64Type>(|v| v as f64);
            Ok(Arc::new(out))
        }
        (D::Float32, D::Float64) => Ok(Arc::new(
            array
                .as_primitive::<Float32Type>()
                .try_unary::<_, Float64Type, _>(|v| {
                    if v.is_finite() {
                        java_parse_double(&java_float_string32(v))
                            .ok_or_else(|| internal(format!("the float {v} has no digits")))
                    } else {
                        Ok(f64::from(v))
                    }
                })?,
        )),
        _ => Err(internal(format!("cannot read {from} as {target}"))),
    }
}

/// Whole numbers as `bigint`.
fn longs(array: &ArrayRef) -> Result<ArrayRef> {
    Ok(match array.data_type() {
        DataType::Int8 => Arc::new(
            array
                .as_primitive::<Int8Type>()
                .unary::<_, Int64Type>(i64::from),
        ),
        DataType::Int16 => Arc::new(
            array
                .as_primitive::<Int16Type>()
                .unary::<_, Int64Type>(i64::from),
        ),
        DataType::Int32 => Arc::new(
            array
                .as_primitive::<Int32Type>()
                .unary::<_, Int64Type>(i64::from),
        ),
        DataType::Int64 => Arc::clone(array),
        other => return Err(internal(format!("{other} is not a whole number"))),
    })
}

/// Each number as Java prints it.
fn text(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    Ok(match array.data_type() {
        DataType::Float32 => {
            let values = array.as_primitive::<Float32Type>().iter();
            values.map(|v| v.map(java_float_string32)).collect()
        }
        DataType::Float64 => {
            let values = array.as_primitive::<Float64Type>().iter();
            values.map(|v| v.map(java_double_string)).collect()
        }
        _ => {
            let wide = longs(array)?;
            let values = wide.as_primitive::<Int64Type>().iter();
            values.map(|v| v.map(|v| v.to_string())).collect()
        }
    })
}

#[cfg(test)]
mod tests;
