// SPDX-License-Identifier: Apache-2.0
//! Writes ORC files as Iceberg's `ORC.WriteBuilder` does (apache-iceberg 1.12.0): the attributes
//! of `ORCSchemaUtil`, and the column statistics a table's manifest records (`OrcMetrics`).
//!
//! Refused, as by Iceberg's Spark writer: `time`, nanosecond timestamps, `variant` and the
//! geospatial types.

use std::sync::Arc;

use arrow_schema::{DataType, Field, SchemaRef};

use super::OrcEncoder;
use super::column::Style;
use super::compress::{Codec, ZLIB_LEVEL};
use super::stats::{ColumnStats, TypedStats};
use crate::error::{FormatError, FormatResult, internal};
use crate::format::Encoder;
use crate::orc::compression::CompressionType;
use crate::orc::schema::{ICEBERG_BINARY_TYPE, ICEBERG_ID};
use crate::request::{ColumnPath, ScalarValue};
use crate::schema_map::FIELD_ID_KEY;
use crate::stats::{ColumnStatistics, Precision};

/// The zlib level of ORC's Java writer when it favours speed (`BEST_SPEED + 1`).
const ZLIB_FAST_LEVEL: u32 = 2;

/// Java's `ORC.WriteBuilder` codec of `write.orc.compression-codec` and
/// `write.orc.compression-strategy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IcebergOrcCodec {
    /// `none`.
    None,
    /// `zlib`; `small`: the `compression` strategy, not `speed`.
    Zlib {
        /// Smaller files, written slower.
        small: bool,
    },
    /// `snappy`.
    Snappy,
    /// `lz4`.
    Lz4,
    /// `zstd`.
    Zstd,
}

/// The settings of an ORC file of an Iceberg table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IcebergOrcOptions {
    /// The codec of the file.
    pub codec: IcebergOrcCodec,
    /// Encoded bytes, before compression, at which a stripe ends.
    pub stripe_bytes: usize,
}

/// An encoder of rows of `schema`, the schema of an Iceberg table's files (every field with its
/// id), into one ORC file. `properties` go into the footer. The statistics of
/// [`WrittenFile`](crate::WrittenFile) have the bounds and the null and NaN counts of every
/// leaf column that is not in a list or a map.
///
/// # Errors
/// `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` for a column type Krishiv does not write as ORC;
/// `INTERNAL_ERROR` for a field without an id, or with one that is not a number.
pub fn iceberg_orc_encoder(
    schema: &SchemaRef,
    options: IcebergOrcOptions,
    properties: &[(&str, &str)],
) -> crate::error::Result<Box<dyn Encoder>> {
    let (kind, zlib_level) = match options.codec {
        IcebergOrcCodec::None => (None, ZLIB_LEVEL),
        IcebergOrcCodec::Zlib { small: true } => (Some(CompressionType::Zlib), ZLIB_LEVEL),
        IcebergOrcCodec::Zlib { small: false } => (Some(CompressionType::Zlib), ZLIB_FAST_LEVEL),
        IcebergOrcCodec::Snappy => (Some(CompressionType::Snappy), ZLIB_LEVEL),
        IcebergOrcCodec::Lz4 => (Some(CompressionType::Lz4), ZLIB_LEVEL),
        IcebergOrcCodec::Zstd => (Some(CompressionType::Zstd), ZLIB_LEVEL),
    };
    let metadata = properties
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    let encoder = OrcEncoder::with(
        schema,
        Style::Iceberg,
        Codec { kind, zlib_level },
        options.stripe_bytes,
        metadata,
    )
    .map_err(|e| e.into_error("an Iceberg ORC file"))?;
    Ok(Box::new(encoder))
}

/// The attributes of `field`'s ORC type.
pub(super) fn attributes(field: &Field) -> FormatResult<Vec<(&'static str, String)>> {
    let id = field.metadata().get(FIELD_ID_KEY);
    // Written as a number is: a reader compares the text with the table's id.
    let id: i32 = id.and_then(|id| id.parse().ok()).ok_or_else(|| {
        FormatError::Other(internal(format!(
            "the column {} of an Iceberg ORC file has no field id",
            field.name()
        )))
    })?;
    let mut out = vec![
        (ICEBERG_ID, id.to_string()),
        ("iceberg.required", (!field.is_nullable()).to_string()),
    ];
    match field.data_type() {
        DataType::Int64 => out.push(("iceberg.long-type", "LONG".to_owned())),
        DataType::Timestamp(..) => out.push(("iceberg.timestamp-unit", "MICROS".to_owned())),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            out.push((ICEBERG_BINARY_TYPE, "BINARY".to_owned()));
        }
        DataType::FixedSizeBinary(length) => {
            let extension = field.metadata().get(crate::ARROW_EXTENSION_KEY);
            if extension.is_some_and(|e| e == crate::UUID_EXTENSION) {
                out.push((ICEBERG_BINARY_TYPE, "UUID".to_owned()));
            } else {
                out.push((ICEBERG_BINARY_TYPE, "FIXED".to_owned()));
                out.push(("iceberg.length", length.to_string()));
            }
        }
        _ => {}
    }
    Ok(out)
}

/// `ty` as ORC stores it, for the check of its Spark type: Iceberg's `uuid` and `fixed` are
/// binaries and a dictionary its values, at any depth.
pub(super) fn stored_type(ty: &DataType) -> DataType {
    let of = |f: &Arc<Field>| {
        let stored = stored_type(f.data_type());
        Arc::new(f.as_ref().clone().with_data_type(stored))
    };
    match ty {
        DataType::FixedSizeBinary(_) => DataType::Binary,
        DataType::Dictionary(_, values) => stored_type(values),
        DataType::Struct(children) => DataType::Struct(children.iter().map(of).collect()),
        DataType::List(element) => DataType::List(of(element)),
        DataType::LargeList(element) => DataType::LargeList(of(element)),
        DataType::Map(entries, sorted) => DataType::Map(of(entries), *sorted),
        _ => ty.clone(),
    }
}

/// The type of a column's values: a dictionary is written as what it stands for.
fn value_type(ty: &DataType) -> &DataType {
    match ty {
        DataType::Dictionary(_, values) => value_type(values),
        _ => ty,
    }
}

/// A leaf column whose statistics a finished file reports.
pub(super) struct Described {
    /// Its column id.
    id: usize,
    path: ColumnPath,
    ty: DataType,
}

/// The leaves of `fields` that are not in a list or a map, with the ids their columns get.
pub(super) fn described(fields: &[Arc<Field>]) -> Vec<Described> {
    fn walk(
        fields: &[Arc<Field>],
        path: &mut Vec<String>,
        id: &mut usize,
        out: &mut Vec<Described>,
    ) {
        for f in fields {
            path.push(f.name().clone());
            *id += 1;
            match value_type(f.data_type()) {
                DataType::Struct(children) => walk(children, path, id, out),
                ty @ (DataType::List(_) | DataType::LargeList(_) | DataType::Map(..)) => {
                    *id += columns_under(ty);
                }
                ty => out.push(Described {
                    id: *id,
                    path: ColumnPath(path.clone()),
                    ty: ty.clone(),
                }),
            }
            path.pop();
        }
    }
    let mut out = Vec::new();
    walk(fields, &mut Vec::new(), &mut 0, &mut out);
    out
}

/// The number of columns nested in a column of type `ty`.
fn columns_under(ty: &DataType) -> usize {
    let of = |f: &Arc<Field>| 1 + columns_under(f.data_type());
    match value_type(ty) {
        DataType::Struct(children) => children.iter().map(of).sum(),
        DataType::List(element) | DataType::LargeList(element) => of(element),
        // The entries are not a column of their own.
        DataType::Map(entries, _) => columns_under(entries.data_type()),
        _ => 0,
    }
}

/// The statistics of the columns `described` in a file of `rows` rows. `stats` is by column id.
pub(super) fn statistics(
    described: &[Described],
    stats: &[ColumnStats],
    rows: u64,
) -> Vec<ColumnStatistics> {
    described
        .iter()
        .filter_map(|column| {
            let s = stats.get(column.id)?;
            let mut out = ColumnStatistics::new(column.path.clone());
            // Every row without a value: a null struct also leaves its fields without one.
            out.null_count = rows
                .checked_sub(s.values)
                .map_or(Precision::Absent, Precision::Exact);
            if let TypedStats::Double { nans, .. } = &s.typed {
                out.nan_count = Precision::Exact(*nans);
            }
            if let Some((min, max)) = bounds(s, &column.ty) {
                out.min = Precision::Exact(min);
                out.max = Precision::Exact(max);
            }
            Some(out)
        })
        .collect()
}

/// The smallest and the largest value of a column of type `ty`, NaN left out. Binaries have none.
fn bounds(stats: &ColumnStats, ty: &DataType) -> Option<(ScalarValue, ScalarValue)> {
    fn both<T>(
        range: (T, T),
        value: impl Fn(T) -> Option<ScalarValue>,
    ) -> Option<(ScalarValue, ScalarValue)> {
        Some((value(range.0)?, value(range.1)?))
    }
    match &stats.typed {
        TypedStats::Boolean { trues } if stats.values > 0 => Some((
            ScalarValue::Boolean(*trues == stats.values),
            ScalarValue::Boolean(*trues > 0),
        )),
        TypedStats::Integer { range, .. } => both((*range)?, |v| match ty {
            DataType::Int64 => Some(ScalarValue::Int64(v)),
            _ => i32::try_from(v).ok().map(ScalarValue::Int32),
        }),
        TypedStats::Date { range } => both((*range)?, |v| {
            i32::try_from(v).ok().map(ScalarValue::Date32)
        }),
        TypedStats::Timestamp { range } => {
            both((*range)?, |v| Some(ScalarValue::TimestampMicros(v)))
        }
        TypedStats::Decimal { range, .. } => {
            let (DataType::Decimal32(precision, scale)
            | DataType::Decimal64(precision, scale)
            | DataType::Decimal128(precision, scale)) = ty
            else {
                return None;
            };
            both((*range)?, |unscaled| {
                Some(ScalarValue::Decimal128 {
                    unscaled,
                    precision: *precision,
                    scale: *scale,
                })
            })
        }
        TypedStats::Double { range, .. } => {
            let (min, max) = (*range)?;
            // -0.0 and 0.0 are equal here but not to every reader: cover both.
            let min = if min == 0.0 { -0.0 } else { min };
            let max = if max == 0.0 { 0.0 } else { max };
            both((min, max), |v| {
                #[expect(clippy::cast_possible_truncation, reason = "the double of a float")]
                Some(match ty {
                    DataType::Float32 => ScalarValue::Float32(v as f32),
                    _ => ScalarValue::Float64(v),
                })
            })
        }
        TypedStats::String { range, .. } => {
            let (min, max) = range.as_ref()?;
            both((min, max), |v| {
                Some(ScalarValue::Utf8(std::str::from_utf8(v).ok()?.to_owned()))
            })
        }
        _ => None,
    }
}

#[cfg(test)]
#[path = "iceberg_tests.rs"]
mod tests;
