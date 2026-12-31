// SPDX-License-Identifier: Apache-2.0
//! The column masks of an Iceberg REST catalog's `read-restrictions` (REST spec of Iceberg 1.12.0,
//! `ReadRestrictions`), value by value.
//!
//! | Action | Types | Result |
//! |---|---|---|
//! | `mask-to-fixed-value` | every readable type | one value per type, for NULL too |
//! | `mask-alphanum` | string | digits `n`, `( ) , . - @` kept, everything else `x` |
//! | `show-first-4`, `show-last-4` | string | four code points kept, the rest as `mask-alphanum` |
//! | `truncate-to-year`, `truncate-to-month` | date, timestamp | the first instant of the period, in UTC |
//! | `sha-256-global` | string, int, long, binary | the digest, or its first 4 or 8 bytes little-endian |
//! | `sha-256-query-local` | the same | the same over a per-query salt and the value |
//!
//! Every action but `mask-to-fixed-value` keeps NULL. An action has a text form ([`MaskAction::text`]) that the
//! plan carries. Iceberg types Krishiv reads under another type (`uuid` as `STRING`, `fixed(n)` as `BINARY`) are
//! named by the [`FixedShape`] of `mask-to-fixed-value`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, PrimitiveArray, StringArray, StringViewArray, StructArray, new_null_array,
};
use arrow_schema::{DataType as ArrowType, TimeUnit};
use krishiv_types::DataType;
use krishiv_types::arrow::{VARIANT_METADATA_FIELD, VARIANT_VALUE_FIELD};
use sha2::{Digest, Sha256};

use crate::cast::datetime::{MICROS_PER_DAY, civil_from_days, days_from_civil};
use crate::error::KernelError;
use crate::hash::hex_lower;

/// The deepest [`FixedShape`] read from text.
const MAX_SHAPE_DEPTH: usize = 64;

/// What `mask-to-fixed-value` puts in place of a string.
const FIXED_STRING: &str = "XXXXXXXX";
/// What it puts in place of a `uuid`.
const FIXED_UUID: &str = "00000000-0000-0000-0000-000000000000";
/// An empty variant object: the metadata of an empty dictionary and an object without fields.
const EMPTY_VARIANT: (&[u8], &[u8]) = (&[1, 0, 0], &[2, 0, 0]);

/// Which fixed value a type takes, where the Arrow type alone does not say it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FixedShape {
    /// The value of the Arrow type: `XXXXXXXX`, zero, false, the epoch, an empty binary, list or map; in a
    /// struct, of every field.
    Default,
    /// An Iceberg `uuid`, read as a string: the nil UUID.
    Uuid,
    /// An Iceberg `fixed(n)`, read as a binary: `n` zero bytes.
    Fixed(u32),
    /// A variant: an empty object.
    Variant,
    /// A struct, field by field.
    Struct(Vec<Self>),
}

impl FixedShape {
    fn write(&self, out: &mut String) {
        match self {
            Self::Default => out.push('_'),
            Self::Uuid => out.push('u'),
            Self::Variant => out.push('v'),
            Self::Fixed(n) => {
                out.push('f');
                out.push_str(&n.to_string());
            }
            Self::Struct(fields) => {
                out.push('{');
                for (i, f) in fields.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    f.write(out);
                }
                out.push('}');
            }
        }
    }

    /// Reads one shape at the start of `text`, and what follows it.
    fn read(text: &str, depth: usize) -> Option<(Self, &str)> {
        let depth = depth.checked_sub(1)?;
        let mut chars = text.chars();
        let first = chars.next()?;
        let mut rest = chars.as_str();
        match first {
            '_' => Some((Self::Default, rest)),
            'u' => Some((Self::Uuid, rest)),
            'v' => Some((Self::Variant, rest)),
            'f' => {
                let end = rest
                    .find(|c: char| !c.is_ascii_digit())
                    .unwrap_or(rest.len());
                let (n, rest) = rest.split_at(end);
                Some((Self::Fixed(n.parse().ok()?), rest))
            }
            '{' => {
                let mut fields = vec![];
                if let Some(rest) = rest.strip_prefix('}') {
                    return Some((Self::Struct(fields), rest));
                }
                loop {
                    let (field, after) = Self::read(rest, depth)?;
                    fields.push(field);
                    if let Some(after) = after.strip_prefix('}') {
                        return Some((Self::Struct(fields), after));
                    }
                    rest = after.strip_prefix(',')?;
                }
            }
            _ => None,
        }
    }
}

/// A mask of a column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaskAction {
    /// `mask-to-fixed-value`: one value for every row, NULL included.
    FixedValue(FixedShape),
    /// `mask-alphanum`.
    Alphanum,
    /// `show-first-4`.
    ShowFirst4,
    /// `show-last-4`.
    ShowLast4,
    /// `truncate-to-year`.
    TruncateToYear,
    /// `truncate-to-month`.
    TruncateToMonth,
    /// `sha-256-global`.
    Sha256Global,
    /// `sha-256-query-local`: a digest that two queries do not share.
    Sha256QueryLocal,
}

impl MaskAction {
    /// The action's text form, which [`Self::parse`] reads.
    #[must_use]
    pub fn text(&self) -> String {
        match self {
            Self::FixedValue(shape) => {
                let mut out = "mask-to-fixed-value:".to_owned();
                shape.write(&mut out);
                out
            }
            Self::Alphanum => "mask-alphanum".to_owned(),
            Self::ShowFirst4 => "show-first-4".to_owned(),
            Self::ShowLast4 => "show-last-4".to_owned(),
            Self::TruncateToYear => "truncate-to-year".to_owned(),
            Self::TruncateToMonth => "truncate-to-month".to_owned(),
            Self::Sha256Global => "sha-256-global".to_owned(),
            Self::Sha256QueryLocal => "sha-256-query-local".to_owned(),
        }
    }

    /// Reads [`Self::text`]; `None` for any other text.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "mask-alphanum" => Self::Alphanum,
            "show-first-4" => Self::ShowFirst4,
            "show-last-4" => Self::ShowLast4,
            "truncate-to-year" => Self::TruncateToYear,
            "truncate-to-month" => Self::TruncateToMonth,
            "sha-256-global" => Self::Sha256Global,
            "sha-256-query-local" => Self::Sha256QueryLocal,
            _ => {
                let shape = text.strip_prefix("mask-to-fixed-value:")?;
                let (shape, rest) = FixedShape::read(shape, MAX_SHAPE_DEPTH)?;
                rest.is_empty().then_some(Self::FixedValue(shape))?
            }
        })
    }

    /// Whether the action takes a column of type `t`. A `uuid` or `fixed(n)` column is a string or a binary
    /// here, which the caller has to refuse itself for the actions of those types.
    #[must_use]
    pub fn takes(&self, t: &DataType) -> bool {
        match self {
            Self::FixedValue(shape) => fixed_takes(shape, t),
            Self::Alphanum | Self::ShowFirst4 | Self::ShowLast4 => *t == DataType::String,
            Self::TruncateToYear | Self::TruncateToMonth => {
                matches!(
                    t,
                    DataType::Date | DataType::Timestamp | DataType::TimestampNtz
                )
            }
            Self::Sha256Global | Self::Sha256QueryLocal => matches!(
                t,
                DataType::String | DataType::Integer | DataType::Long | DataType::Binary
            ),
        }
    }

    /// Whether the result may be NULL where the input may.
    #[must_use]
    pub fn keeps_null(&self) -> bool {
        !matches!(self, Self::FixedValue(_))
    }
}

fn fixed_takes(shape: &FixedShape, t: &DataType) -> bool {
    match (shape, t) {
        (FixedShape::Uuid, t) => *t == DataType::String,
        (FixedShape::Fixed(_), t) => *t == DataType::Binary,
        (FixedShape::Variant, t) => *t == DataType::Variant,
        (FixedShape::Struct(shapes), DataType::Struct(s)) => {
            shapes.len() == s.fields().len()
                && shapes
                    .iter()
                    .zip(s.fields())
                    .all(|(shape, f)| fixed_takes(shape, f.data_type()))
        }
        (FixedShape::Struct(_), _) => false,
        (FixedShape::Default, DataType::Struct(s)) => s
            .fields()
            .iter()
            .all(|f| fixed_takes(&FixedShape::Default, f.data_type())),
        (FixedShape::Default, t) => matches!(
            t,
            DataType::Boolean
                | DataType::Byte
                | DataType::Short
                | DataType::Integer
                | DataType::Long
                | DataType::Float
                | DataType::Double
                | DataType::String
                | DataType::Binary
                | DataType::Decimal(_)
                | DataType::Date
                | DataType::Timestamp
                | DataType::TimestampNtz
                | DataType::TimestampNanos { .. }
                | DataType::TimestampNtzNanos { .. }
                | DataType::Time { .. }
                | DataType::Array(_)
                | DataType::Map(_)
        ),
    }
}

/// `col` under `action`. String and binary columns are `Utf8` and `Binary`; `salt` is the query's salt, which
/// [`MaskAction::Sha256QueryLocal`] needs. For `mask-to-fixed-value` see [`fixed_value`].
///
/// # Errors
/// `INTERNAL_ERROR` for a type the action does not take or a missing salt, `DATETIME_OVERFLOW` for a timestamp
/// whose period starts before the first instant a timestamp holds.
pub fn mask(
    action: &MaskAction,
    col: &dyn Array,
    salt: Option<&[u8]>,
) -> Result<ArrayRef, KernelError> {
    match action {
        MaskAction::FixedValue(shape) => fixed_value(shape, col.data_type(), col.len()),
        MaskAction::Alphanum => map_strings(col, |s, out| out.extend(s.chars().map(mask_char))),
        MaskAction::ShowFirst4 => map_strings(col, |s, out| {
            let kept = s.char_indices().nth(4).map_or(s.len(), |(i, _)| i);
            let (kept, rest) = s.split_at(kept);
            out.push_str(kept);
            out.extend(rest.chars().map(mask_char));
        }),
        MaskAction::ShowLast4 => map_strings(col, |s, out| {
            let kept = s.char_indices().rev().nth(3).map_or(0, |(i, _)| i);
            let (rest, kept) = s.split_at(kept);
            out.extend(rest.chars().map(mask_char));
            out.push_str(kept);
        }),
        MaskAction::TruncateToYear => truncate(col, true),
        MaskAction::TruncateToMonth => truncate(col, false),
        MaskAction::Sha256Global => sha256(col, &[]),
        MaskAction::Sha256QueryLocal => match salt {
            Some(salt) if !salt.is_empty() => sha256(col, salt),
            _ => Err(KernelError::internal("a query-local digest without a salt")),
        },
    }
}

fn wrong_type(col: &dyn Array) -> KernelError {
    KernelError::internal(format!("a column mask over {}", col.data_type()))
}

const fn mask_char(c: char) -> char {
    match c {
        '0'..='9' => 'n',
        '(' | ')' | ',' | '.' | '-' | '@' => c,
        _ => 'x',
    }
}

/// A string column value by value. No action makes a value longer, so the offsets always fit.
fn map_strings(
    col: &dyn Array,
    mut f: impl FnMut(&str, &mut String),
) -> Result<ArrayRef, KernelError> {
    let col = col.as_string_opt::<i32>().ok_or_else(|| wrong_type(col))?;
    let mut scratch = String::new();
    let mut out = arrow_array::builder::StringBuilder::with_capacity(col.len(), 0);
    for v in col {
        match v {
            Some(v) => {
                scratch.clear();
                f(v, &mut scratch);
                out.append_value(&scratch);
            }
            None => out.append_null(),
        }
    }
    Ok(Arc::new(out.finish()))
}

/// The first day of the year or month that holds `day`.
fn period_start(day: i64, year: bool) -> Option<i64> {
    let (y, m, _) = civil_from_days(day);
    days_from_civil(y, if year { 1 } else { m }, 1)
}

fn truncate(col: &dyn Array, year: bool) -> Result<ArrayRef, KernelError> {
    let overflow = |row| KernelError::datetime_overflow(row, "truncate a masked date or timestamp");
    match col.data_type() {
        ArrowType::Date32 => {
            let out = col
                .as_primitive::<Date32Type>()
                .iter()
                .enumerate()
                .map(|(row, day)| {
                    day.map(|day| {
                        period_start(i64::from(day), year)
                            .and_then(|d| i32::try_from(d).ok())
                            .ok_or_else(|| overflow(row))
                    })
                    .transpose()
                })
                .collect::<Result<PrimitiveArray<Date32Type>, _>>()?;
            Ok(Arc::new(out))
        }
        ArrowType::Timestamp(TimeUnit::Microsecond, tz) => {
            let out = col
                .as_primitive::<TimestampMicrosecondType>()
                .iter()
                .enumerate()
                .map(|(row, t)| {
                    t.map(|t| {
                        period_start(t.div_euclid(MICROS_PER_DAY), year)
                            .and_then(|d| d.checked_mul(MICROS_PER_DAY))
                            .ok_or_else(|| overflow(row))
                    })
                    .transpose()
                })
                .collect::<Result<PrimitiveArray<TimestampMicrosecondType>, _>>()?;
            Ok(Arc::new(out.with_timezone_opt(tz.clone())))
        }
        _ => Err(wrong_type(col)),
    }
}

fn sha256(col: &dyn Array, salt: &[u8]) -> Result<ArrayRef, KernelError> {
    let digest = |v: &[u8]| -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(salt);
        h.update(v);
        h.finalize().into()
    };
    let too_long = |width: usize| KernelError::out_of_memory(col.len().saturating_mul(width));
    let fits = |width: usize| {
        col.len()
            .checked_mul(width)
            .is_some_and(|n| i32::try_from(n).is_ok())
    };
    Ok(match col.data_type() {
        ArrowType::Utf8 => {
            if !fits(64) {
                return Err(too_long(64));
            }
            let out: StringArray = col
                .as_string::<i32>()
                .iter()
                .map(|v| v.map(|v| hex_lower(&digest(v.as_bytes()))))
                .collect();
            Arc::new(out)
        }
        ArrowType::Binary => {
            if !fits(32) {
                return Err(too_long(32));
            }
            let out: BinaryArray = col
                .as_binary::<i32>()
                .iter()
                .map(|v| v.map(&digest))
                .collect();
            Arc::new(out)
        }
        ArrowType::Int32 => {
            let out: Int32Array = col.as_primitive::<Int32Type>().unary(|v| {
                let [a, b, c, d, ..] = digest(&v.to_le_bytes());
                i32::from_le_bytes([a, b, c, d])
            });
            Arc::new(out)
        }
        ArrowType::Int64 => {
            let out: Int64Array = col.as_primitive::<Int64Type>().unary(|v| {
                let [a, b, c, d, e, f, g, h, ..] = digest(&v.to_le_bytes());
                i64::from_le_bytes([a, b, c, d, e, f, g, h])
            });
            Arc::new(out)
        }
        _ => return Err(wrong_type(col)),
    })
}

/// `rows` rows of the fixed value of `shape`, as a column of type `ty` with no NULL.
///
/// # Errors
/// `INTERNAL_ERROR` for a type `shape` does not fit, `UNABLE_TO_ACQUIRE_MEMORY` when the values do not fit in
/// one column.
pub fn fixed_value(
    shape: &FixedShape,
    ty: &ArrowType,
    rows: usize,
) -> Result<ArrayRef, KernelError> {
    let text = match shape {
        FixedShape::Uuid => FIXED_UUID,
        _ => FIXED_STRING,
    };
    match (shape, ty) {
        (FixedShape::Default | FixedShape::Uuid, ArrowType::Utf8) => {
            check_size(rows, text.len())?;
            Ok(Arc::new(StringArray::from_iter_values(
                std::iter::repeat_n(text, rows),
            )))
        }
        (FixedShape::Default | FixedShape::Uuid, ArrowType::LargeUtf8) => Ok(Arc::new(
            LargeStringArray::from_iter_values(std::iter::repeat_n(text, rows)),
        )),
        (FixedShape::Default | FixedShape::Uuid, ArrowType::Utf8View) => Ok(Arc::new(
            StringViewArray::from_iter_values(std::iter::repeat_n(text, rows)),
        )),
        (FixedShape::Fixed(n), _) => zero_bytes(*n, ty, rows),
        (FixedShape::Variant, ArrowType::Struct(fields)) => {
            let children = fields
                .iter()
                .map(|f| {
                    let bytes = match f.name().as_str() {
                        VARIANT_METADATA_FIELD => EMPTY_VARIANT.0,
                        VARIANT_VALUE_FIELD => EMPTY_VARIANT.1,
                        _ => return Err(misfit(ty)),
                    };
                    repeat_bytes(bytes, f.data_type(), rows)
                })
                .collect::<Result<Vec<_>, _>>()?;
            structs(fields, children, rows)
        }
        (FixedShape::Struct(shapes), ArrowType::Struct(fields)) if shapes.len() == fields.len() => {
            let children = shapes
                .iter()
                .zip(fields)
                .map(|(shape, f)| fixed_value(shape, f.data_type(), rows))
                .collect::<Result<Vec<_>, _>>()?;
            structs(fields, children, rows)
        }
        (FixedShape::Default, ArrowType::Struct(fields)) => {
            let children = fields
                .iter()
                .map(|f| fixed_value(&FixedShape::Default, f.data_type(), rows))
                .collect::<Result<Vec<_>, _>>()?;
            structs(fields, children, rows)
        }
        (
            FixedShape::Default,
            ArrowType::Boolean
            | ArrowType::Int8
            | ArrowType::Int16
            | ArrowType::Int32
            | ArrowType::Int64
            | ArrowType::Float32
            | ArrowType::Float64
            | ArrowType::Decimal64(..)
            | ArrowType::Decimal128(..)
            | ArrowType::Date32
            | ArrowType::Timestamp(..)
            | ArrowType::Time64(_)
            | ArrowType::Binary
            | ArrowType::LargeBinary
            | ArrowType::BinaryView
            | ArrowType::List(_)
            | ArrowType::LargeList(_)
            | ArrowType::Map(..),
        ) => zeroed(ty, rows),
        _ => Err(misfit(ty)),
    }
}

fn misfit(ty: &ArrowType) -> KernelError {
    KernelError::internal(format!("no fixed mask value of type {ty}"))
}

fn check_size(rows: usize, width: usize) -> Result<(), KernelError> {
    let bytes = rows.saturating_mul(width);
    i32::try_from(bytes)
        .map(|_| ())
        .map_err(|_| KernelError::out_of_memory(bytes))
}

/// `rows` non-NULL rows whose bytes are all zero: 0, false, the epoch, midnight, an empty binary, list or map.
fn zeroed(ty: &ArrowType, rows: usize) -> Result<ArrayRef, KernelError> {
    let data = new_null_array(ty, rows)
        .into_data()
        .into_builder()
        .null_count(0)
        .nulls(None)
        .build()
        .map_err(|e| KernelError::internal(e.to_string()))?;
    Ok(arrow_array::make_array(data))
}

fn zero_bytes(n: u32, ty: &ArrowType, rows: usize) -> Result<ArrayRef, KernelError> {
    let n = usize::try_from(n).map_err(|_| misfit(ty))?;
    check_size(rows, n)?;
    repeat_bytes(&vec![0_u8; n], ty, rows)
}

fn repeat_bytes(bytes: &[u8], ty: &ArrowType, rows: usize) -> Result<ArrayRef, KernelError> {
    check_size(rows, bytes.len())?;
    let values = std::iter::repeat_n(bytes, rows);
    Ok(match ty {
        ArrowType::Binary => Arc::new(BinaryArray::from_iter_values(values)),
        ArrowType::LargeBinary => Arc::new(LargeBinaryArray::from_iter_values(values)),
        ArrowType::BinaryView => Arc::new(BinaryViewArray::from_iter_values(values)),
        _ => return Err(misfit(ty)),
    })
}

fn structs(
    fields: &arrow_schema::Fields,
    children: Vec<ArrayRef>,
    rows: usize,
) -> Result<ArrayRef, KernelError> {
    StructArray::try_new_with_length(fields.clone(), children, None, rows)
        .map(|a| Arc::new(a) as ArrayRef)
        .map_err(|e| KernelError::internal(e.to_string()))
}

#[cfg(test)]
mod tests;
