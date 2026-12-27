// SPDX-License-Identifier: Apache-2.0
//! Row-group pruning by the statistics of shredded variant fields
//! (design 0.4-VS1 §4-5).
//!
//! A conjunct on a requested field may skip a row group only when no strict
//! field of any request can raise in it: skipping must not hide an error that
//! Spark would raise for a row of that group. A field is *proven* in a row
//! group when every residual `value` column on its path is all null there, so
//! each value sits in the typed leaf, and the leaf's type converts to the
//! requested type without failing or rounding.

use arrow_schema::{DataType, Fields};
use krishiv_kernels::variant::{PathSegment, parse_path_or_raise};
use krishiv_types::DataType as SparkType;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;

use super::meta::{ParquetMetadata, column_statistics};
use super::variant_read::{arrow_field, struct_child};
use crate::request::{ColumnPath, PushdownExpr};
use crate::request::{VariantField, VariantFieldKind, VariantRequest};
use crate::stats::{FileStatistics, Precision, TriState, prune};

/// The index (into the Parquet leaves) of the typed leaf that holds every
/// value of `field` in `row_group`, or `None` when that is not proven.
pub(super) fn proven_leaf(
    leaves: &[&[String]],
    file: &Fields,
    footer: &ParquetMetaData,
    row_group: usize,
    column: &[String],
    field: &VariantField,
) -> Option<usize> {
    if field.kind != VariantFieldKind::Value {
        return None;
    }
    let function = if field.fail_on_error {
        "variant_get"
    } else {
        "try_variant_get"
    };
    let segments = parse_path_or_raise(&field.path, function).ok()?;
    let chunks = footer.row_group(row_group);
    let index = |path: &[String]| leaves.iter().position(|l| *l == path);
    let all_null = |path: &[String]| {
        index(path).is_some_and(|i| {
            let chunk = chunks.column(i);
            chunk.statistics().and_then(Statistics::null_count_opt)
                == u64::try_from(chunk.num_values()).ok()
        })
    };
    let mut node = column.to_vec();
    for segment in &segments {
        if !all_null(&child(&node, "value")) {
            return None;
        }
        let PathSegment::Key(key) = segment else {
            return None;
        };
        node.push("typed_value".to_owned());
        node.push(key.clone());
    }
    if !all_null(&child(&node, "value")) {
        return None;
    }
    let group = arrow_field(file, &node)?;
    let typed = struct_child(group, "typed_value")?;
    if !widens(typed, &field.data_type) {
        return None;
    }
    index(&child(&node, "typed_value"))
}

/// Whether the statistics of `row_group` show that no row of it matches
/// every one of `predicates`, and that no requested field can raise in it.
pub(super) fn excludes(
    meta: &ParquetMetadata,
    row_group: usize,
    rows: Precision<u64>,
    requests: &[VariantRequest],
    predicates: &[PushdownExpr],
) -> bool {
    if predicates.is_empty() {
        return false;
    }
    let schema = meta.reader.parquet_schema();
    let parts: Vec<&[String]> = schema.columns().iter().map(|c| c.path().parts()).collect();
    let footer = meta.reader.metadata();
    let mut columns = Vec::new();
    for request in requests {
        for (i, field) in request.fields.iter().enumerate() {
            let column = &request.column.0;
            let Some(leaf) = proven_leaf(
                &parts,
                meta.reader.schema().fields(),
                footer,
                row_group,
                column,
                field,
            ) else {
                if field.may_raise() {
                    return false;
                }
                continue;
            };
            let mut path = column.clone();
            path.push(i.to_string());
            let descriptor = schema.column(leaf);
            let typed = descriptor.path().parts();
            let Some(dt) = arrow_field(meta.reader.schema().fields(), typed) else {
                continue;
            };
            // The bounds take the requested integer type: the literals of the
            // predicate have it, and statistics of another width do not compare.
            let requested = match field.data_type {
                SparkType::Byte => Some(DataType::Int8),
                SparkType::Short => Some(DataType::Int16),
                SparkType::Integer => Some(DataType::Int32),
                SparkType::Long => Some(DataType::Int64),
                _ => None,
            };
            columns.push(column_statistics(
                ColumnPath(path),
                &descriptor,
                requested.as_ref().unwrap_or(dt),
                footer.row_group(row_group).column(leaf).statistics(),
                meta.legacy_writer,
            ));
        }
    }
    let stats = FileStatistics {
        rows,
        bytes: Precision::Absent,
        columns,
    };
    predicates
        .iter()
        .any(|p| prune(p, &stats) == TriState::False)
}

fn child(node: &[String], name: &str) -> Vec<String> {
    let mut path = node.to_vec();
    path.push(name.to_owned());
    path
}

/// Whether every value of a typed leaf converts to `to` without failing or
/// rounding.
fn widens(from: &DataType, to: &SparkType) -> bool {
    match (from, to) {
        (DataType::Boolean, SparkType::Boolean)
        | (DataType::Int8, SparkType::Byte | SparkType::Short)
        | (DataType::Int8 | DataType::Int16 | DataType::Int32, SparkType::Integer)
        | (DataType::Int16, SparkType::Short)
        | (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64, SparkType::Long)
        | (DataType::Float32, SparkType::Float)
        | (DataType::Float64, SparkType::Double)
        | (DataType::Date32, SparkType::Date)
        | (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, SparkType::String) => true,
        (DataType::Decimal128(p, s), SparkType::Decimal(d)) => {
            *p == d.precision() && i16::from(*s) == i16::from(d.scale())
        }
        _ => false,
    }
}
