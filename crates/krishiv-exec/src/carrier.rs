// SPDX-License-Identifier: Apache-2.0
//! Moving a value between decimal carriers (design P2-T160), and a calendar interval between its internal struct
//! and Arrow's `Interval(MonthDayNano)` at the session edges (ADR 0009 update 2026-11-06), and strings and
//! binaries between their view and offset carriers, lists between their offset widths, nested fields under the
//! target's names.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use arrow_array::types::{
    Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType,
};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, FixedSizeListArray, GenericBinaryArray, GenericListArray,
    GenericStringArray, ListArray, MapArray, OffsetSizeTrait, PrimitiveArray, StringViewArray,
    StructArray,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer, i256};
use arrow_schema::{ArrowError, DataType, FieldRef};
use krishiv_common::error::KrishivError;

use crate::error::internal;

fn arrow_error(e: &ArrowError) -> KrishivError {
    internal(e.to_string())
}

fn list<O: OffsetSizeTrait>(
    a: &GenericListArray<O>,
    item: &FieldRef,
) -> Result<GenericListArray<O>, KrishivError> {
    GenericListArray::try_new(
        Arc::clone(item),
        a.offsets().clone(),
        recarried_array(a.values(), item.data_type())?,
        a.nulls().cloned(),
    )
    .map_err(|e| arrow_error(&e))
}

/// `a` under the other offset width. Only the values its rows cover are kept, so a slice of a long array
/// converts when its own rows fit.
fn reoffset<I: OffsetSizeTrait, O: OffsetSizeTrait>(
    a: &GenericListArray<I>,
    item: &FieldRef,
) -> Result<GenericListArray<O>, KrishivError> {
    let offsets = a.value_offsets();
    let first = offsets.first().map_or(0, |o| o.as_usize());
    let end = offsets.last().map_or(0, |o| o.as_usize());
    let rebased = offsets
        .iter()
        .map(|o| O::from_usize(o.as_usize() - first))
        .collect::<Option<Vec<O>>>()
        .ok_or_else(|| {
            internal(format!(
                "{} list values do not fit 32-bit offsets",
                end - first
            ))
        })?;
    let values = a.values().slice(first, end - first);
    GenericListArray::try_new(
        Arc::clone(item),
        OffsetBuffer::new(ScalarBuffer::from(rebased)),
        recarried_array(&values, item.data_type())?,
        a.nulls().cloned(),
    )
    .map_err(|e| arrow_error(&e))
}

/// Fails unless the bytes of `values` fit offsets of width `O` (the array builders panic there instead).
fn check_bytes<O: OffsetSizeTrait, V: AsRef<[u8]>>(
    values: impl Iterator<Item = Option<V>>,
    to: &DataType,
) -> Result<(), KrishivError> {
    let total = values
        .flatten()
        .try_fold(0_usize, |sum, v| sum.checked_add(v.as_ref().len()));
    match total.and_then(O::from_usize) {
        Some(_) => Ok(()),
        None => Err(internal(format!(
            "the values do not fit the 32-bit offsets of {to}"
        ))),
    }
}

/// `a`, a string array of another carrier, with offsets of width `O`.
fn strings<O: OffsetSizeTrait>(a: &ArrayRef, to: &DataType) -> Result<ArrayRef, KrishivError> {
    macro_rules! collect {
        ($array:expr) => {{
            let array = $array;
            check_bytes::<O, _>(array.iter(), to)?;
            Arc::new(array.iter().collect::<GenericStringArray<O>>())
        }};
    }
    Ok(match a.data_type() {
        DataType::Utf8 => collect!(a.as_string::<i32>()),
        DataType::LargeUtf8 => collect!(a.as_string::<i64>()),
        DataType::Utf8View => collect!(a.as_string_view()),
        from => return Err(internal(format!("no carrier change from {from} to {to}"))),
    })
}

/// [`strings`] for binary arrays.
fn binaries<O: OffsetSizeTrait>(a: &ArrayRef, to: &DataType) -> Result<ArrayRef, KrishivError> {
    macro_rules! collect {
        ($array:expr) => {{
            let array = $array;
            check_bytes::<O, _>(array.iter(), to)?;
            Arc::new(array.iter().collect::<GenericBinaryArray<O>>())
        }};
    }
    Ok(match a.data_type() {
        DataType::Binary => collect!(a.as_binary::<i32>()),
        DataType::LargeBinary => collect!(a.as_binary::<i64>()),
        DataType::BinaryView => collect!(a.as_binary_view()),
        from => return Err(internal(format!("no carrier change from {from} to {to}"))),
    })
}

/// The decimal array `a`, of any width, on the carrier `T`, through `i256`. `narrow` is `None` for a value
/// `T` does not hold.
fn through_i256<T: DecimalType>(
    a: &ArrayRef,
    p: u8,
    s: i8,
    narrow: impl Fn(i256) -> Option<T::Native>,
) -> Result<ArrayRef, KrishivError> {
    let wide: PrimitiveArray<Decimal256Type> = match a.data_type() {
        DataType::Decimal32(..) => a
            .as_primitive::<Decimal32Type>()
            .unary(|v| i256::from_i128(i128::from(v))),
        DataType::Decimal64(..) => a
            .as_primitive::<Decimal64Type>()
            .unary(|v| i256::from_i128(i128::from(v))),
        DataType::Decimal128(..) => a.as_primitive::<Decimal128Type>().unary(i256::from_i128),
        DataType::Decimal256(..) => a.as_primitive::<Decimal256Type>().clone(),
        from => {
            return Err(internal(format!(
                "no carrier change from {from} to a decimal"
            )));
        }
    };
    let out = wide
        .try_unary::<_, T, _>(|v| {
            narrow(v).ok_or_else(|| {
                ArrowError::CastError(format!("{v} does not fit the narrower decimal carrier"))
            })
        })
        .map_err(|e| arrow_error(&e))?
        .with_precision_and_scale(p, s)
        .map_err(|e| arrow_error(&e))?;
    Ok(Arc::new(out))
}

fn structure(a: &StructArray, fields: &arrow_schema::Fields) -> Result<StructArray, KrishivError> {
    let columns = a
        .columns()
        .iter()
        .zip(fields)
        .map(|(c, f)| recarried_array(c, f.data_type()))
        .collect::<Result<Vec<_>, _>>()?;
    StructArray::try_new(fields.clone(), columns, a.nulls().cloned()).map_err(|e| arrow_error(&e))
}

/// A calendar interval whose microseconds overflow `i64` nanoseconds at the edge: Spark's `ArrowWriter` fails there
/// with `Math.multiplyExact`'s `ArithmeticException` ("long overflow"), which carries no error class. The nearest class
/// is `ARITHMETIC_OVERFLOW`, whose template always names `spark.sql.ansi.enabled`, although turning ANSI off does not
/// avoid this error (the edge conversion is exact in every mode).
fn calendar_overflow() -> KrishivError {
    krishiv_common::error::ArithmeticOverflow {
        message: "long overflow".to_owned(),
        alternative: String::new(),
        config: "\"spark.sql.ansi.enabled\"".to_owned(),
    }
    .into()
}

/// `a` on the decimal carrier `(p, s)` of `to`.
fn decimal(a: &ArrayRef, to: &DataType, p: u8, s: i8) -> Result<ArrayRef, KrishivError> {
    let out: ArrayRef = match (a.data_type(), to) {
        (DataType::Decimal32(..), DataType::Decimal64(..)) => Arc::new(
            a.as_primitive::<Decimal32Type>()
                .unary::<_, Decimal64Type>(i64::from)
                .with_precision_and_scale(p, s)
                .map_err(|e| arrow_error(&e))?,
        ),
        (DataType::Decimal128(..), DataType::Decimal64(..)) => Arc::new(
            a.as_primitive::<Decimal128Type>()
                .try_unary::<_, Decimal64Type, _>(|v| {
                    i64::try_from(v).map_err(|e| ArrowError::CastError(e.to_string()))
                })
                .map_err(|e| arrow_error(&e))?
                .with_precision_and_scale(p, s)
                .map_err(|e| arrow_error(&e))?,
        ),
        (DataType::Decimal32(..), DataType::Decimal128(..)) => Arc::new(
            a.as_primitive::<Decimal32Type>()
                .unary::<_, Decimal128Type>(i128::from)
                .with_precision_and_scale(p, s)
                .map_err(|e| arrow_error(&e))?,
        ),
        (DataType::Decimal64(..), DataType::Decimal128(..)) => Arc::new(
            a.as_primitive::<Decimal64Type>()
                .unary::<_, Decimal128Type>(i128::from)
                .with_precision_and_scale(p, s)
                .map_err(|e| arrow_error(&e))?,
        ),
        (_, DataType::Decimal32(..)) => through_i256::<Decimal32Type>(a, p, s, |v| {
            v.to_i128().and_then(|v| i32::try_from(v).ok())
        })?,
        (_, DataType::Decimal64(..)) => through_i256::<Decimal64Type>(a, p, s, |v| {
            v.to_i128().and_then(|v| i64::try_from(v).ok())
        })?,
        (_, DataType::Decimal128(..)) => through_i256::<Decimal128Type>(a, p, s, i256::to_i128)?,
        _ => through_i256::<Decimal256Type>(a, p, s, Some)?,
    };
    Ok(out)
}

/// A vector carrier as the plain list every expression and every edge reads (design P3-T075 §5): the offsets are
/// `0, N, 2N, ..` and the values (and their nulls) are shared, not copied. A null row becomes an empty null slot, as a
/// list builder writes it, so the values of the non-null rows are gathered.
///
/// # Errors
/// `INTERNAL_ERROR` when `N` times the rows does not fit the `i32` offsets (it cannot under the length bound for a
/// batch of 32,767 rows or fewer; it is checked, not assumed).
pub fn fixed_to_list(l: &FixedSizeListArray, item: &FieldRef) -> Result<ListArray, KrishivError> {
    let n = usize::try_from(l.value_length())
        .map_err(|_| internal("a negative vector length".to_owned()))?;
    let rows = l.len();
    let overflow = || {
        internal(format!(
            "{rows} vectors of length {n} overflow list offsets"
        ))
    };
    let total = rows.checked_mul(n).ok_or_else(overflow)?;
    i32::try_from(total).map_err(|_| overflow())?;
    if l.null_count() == 0 {
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(n, rows));
        return GenericListArray::try_new(
            Arc::clone(item),
            offsets,
            recarried_array(l.values(), item.data_type())?,
            None,
        )
        .map_err(|e| arrow_error(&e));
    }
    // Valid rows only: each contributes its `n` values, a null row none.
    let mut take = Vec::with_capacity(total);
    let mut lengths = Vec::with_capacity(rows);
    for row in 0..rows {
        if l.is_valid(row) {
            let start = u32::try_from(row * n).map_err(|_| overflow())?;
            take.extend(start..start + u32::try_from(n).map_err(|_| overflow())?);
            lengths.push(n);
        } else {
            lengths.push(0);
        }
    }
    let values = arrow_select::take::take(
        l.values().as_ref(),
        &PrimitiveArray::<UInt32Type>::from(take),
        None,
    )
    .map_err(|e| arrow_error(&e))?;
    GenericListArray::try_new(
        Arc::clone(item),
        OffsetBuffer::from_lengths(lengths),
        recarried_array(&values, item.data_type())?,
        l.nulls().cloned(),
    )
    .map_err(|e| arrow_error(&e))
}

/// `a` as `to`, which differs at most in decimal carriers, in string and binary carriers (views and either
/// offset width), in the offset width of a list (all nested ones included), in nested field names, and in a
/// vector carrier (`FixedSizeList`) read as a plain list.
///
/// # Errors
/// `INTERNAL_ERROR` for any other difference, a decimal too large for the narrower carrier (it is above its
/// declared precision), or values that do not fit 32-bit offsets.
pub fn recarried_array(a: &ArrayRef, to: &DataType) -> Result<ArrayRef, KrishivError> {
    if a.data_type() == to {
        return Ok(Arc::clone(a));
    }
    // A calendar interval at the session edges (ADR 0009 update 2026-11-06): the internal struct of
    // microseconds becomes Arrow's `Interval(MonthDayNano)` and back.
    if let Some(c) = krishiv_types::calendar::Calendars::of(a.as_ref())
        && matches!(
            to,
            DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano)
        )
    {
        return krishiv_types::calendar::to_month_day_nano(&c)
            .map(|m| Arc::new(m) as ArrayRef)
            .map_err(|_| calendar_overflow());
    }
    if krishiv_types::arrow::is_calendar_struct(to)
        && let Some(m) = a.as_primitive_opt::<arrow_array::types::IntervalMonthDayNanoType>()
    {
        return Ok(krishiv_types::calendar::from_month_day_nano(m));
    }
    // A vector carrier read as a plain list (an expression input, an edge or a sink).
    if let (Some(l), DataType::List(item)) = (a.as_fixed_size_list_opt(), to) {
        return Ok(Arc::new(fixed_to_list(l, item)?));
    }
    Ok(match to {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => decimal(a, to, *p, *s)?,
        DataType::List(item) => match a.data_type() {
            DataType::LargeList(_) => Arc::new(reoffset::<i64, i32>(a.as_list(), item)?),
            _ => Arc::new(list(a.as_list::<i32>(), item)?),
        },
        DataType::LargeList(item) => match a.data_type() {
            DataType::List(_) => Arc::new(reoffset::<i32, i64>(a.as_list(), item)?),
            _ => Arc::new(list(a.as_list::<i64>(), item)?),
        },
        DataType::Utf8 => strings::<i32>(a, to)?,
        DataType::LargeUtf8 => strings::<i64>(a, to)?,
        DataType::Binary => binaries::<i32>(a, to)?,
        DataType::LargeBinary => binaries::<i64>(a, to)?,
        DataType::FixedSizeList(item, n) => {
            let l = a.as_fixed_size_list();
            Arc::new(
                FixedSizeListArray::try_new(
                    Arc::clone(item),
                    *n,
                    recarried_array(l.values(), item.data_type())?,
                    l.nulls().cloned(),
                )
                .map_err(|e| arrow_error(&e))?,
            )
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return Err(internal(format!("map entries of type {to}")));
            };
            let m = a.as_map();
            Arc::new(
                MapArray::try_new(
                    Arc::clone(entries),
                    m.offsets().clone(),
                    structure(m.entries(), fields)?,
                    m.nulls().cloned(),
                    *sorted,
                )
                .map_err(|e| arrow_error(&e))?,
            )
        }
        DataType::Struct(fields) => Arc::new(structure(a.as_struct(), fields)?),
        // Strings and binaries onto the view carriers the analyzer types them with (a registered
        // table's, at any depth). Built here rather than by `arrow_cast::cast`: a cast to a type
        // known only at run time links Arrow's whole cast table into the binary (+4.4 MB, #1073).
        DataType::Utf8View => match a.data_type() {
            DataType::Utf8 => Arc::new(StringViewArray::from(a.as_string::<i32>())),
            DataType::LargeUtf8 => Arc::new(StringViewArray::from(a.as_string::<i64>())),
            from => return Err(internal(format!("no carrier change from {from} to {to}"))),
        },
        DataType::BinaryView => match a.data_type() {
            DataType::Binary => Arc::new(BinaryViewArray::from(a.as_binary::<i32>())),
            DataType::LargeBinary => Arc::new(BinaryViewArray::from(a.as_binary::<i64>())),
            from => return Err(internal(format!("no carrier change from {from} to {to}"))),
        },
        other => {
            return Err(internal(format!(
                "no carrier change from {} to {other}",
                a.data_type()
            )));
        }
    })
}

#[cfg(test)]
mod tests;
