// SPDX-License-Identifier: Apache-2.0
//! The metrics of an imported file, read from its footer under the table's name mapping and
//! metrics modes, as Java's `ParquetUtil.footerMetrics` and `OrcMetrics.fromInputFile`.

use iceberg::spec::{DataFileFormat, Schema};
use krishiv_io::{
    ColumnStatistics, FileMetadata, FileStatistics, MappedField, Precision, ScalarValue,
};

use super::name_mapping::{file_ids, resolve};
use crate::iceberg_v0::scan::schema_fields;
use crate::plan::file_metrics::{FileMetrics, file_metrics};
use crate::plan::{IcebergType, MetricsMode};

/// The metrics of the file `meta` describes. Avro has none, only its row count.
pub(super) fn imported_metrics(
    meta: &dyn FileMetadata,
    format: DataFileFormat,
    schema: &Schema,
    mapping: &[MappedField],
    mode: impl Fn(i32) -> MetricsMode,
) -> FileMetrics {
    if format == DataFileFormat::Avro {
        return FileMetrics::default();
    }
    let own = file_ids(&meta.schema());
    let names = own.as_deref().unwrap_or(mapping);
    let fields = schema_fields(schema);
    let mut columns = Vec::new();
    for col in meta.footer_columns() {
        let Some(id) = resolve(&col.path.0, names, schema) else {
            continue;
        };
        let Some(field) = fields.iter().find(|f| f.id == id) else {
            continue;
        };
        // One row group without statistics leaves the column without any metric.
        let Some(nulls) = col.null_count.exact().copied() else {
            continue;
        };
        let has_bounds = col.min.value().is_some() && col.max.value().is_some();
        // An INT96 timestamp (what Spark writes by default) has no metrics in Java; its footer
        // shows here as a column with values and no bounds.
        if format == DataFileFormat::Parquet
            && matches!(field.ty, IcebergType::Timestamp | IcebergType::Timestamptz)
            && !has_bounds
            && meta.statistics().rows.exact() != Some(&nulls)
        {
            continue;
        }
        // A bound may be a shortened string (the footer need not say so), which bounds the column all
        // the same: Java takes it as it is.
        let bound = |v: &Precision<ScalarValue>| {
            v.value()
                .and_then(|v| promote(v, &field.ty))
                .map_or(Precision::Absent, Precision::Exact)
        };
        let mut renamed = ColumnStatistics::new(field.path.clone());
        renamed.null_count = Precision::Exact(nulls);
        renamed.min = bound(&col.min);
        renamed.max = bound(&col.max);
        columns.push(renamed);
    }
    let mut stats = FileStatistics::default();
    stats.rows = meta.statistics().rows;
    stats.columns = columns;
    let mut out = file_metrics(&stats, &fields, &mode);
    for (path, bytes) in meta.column_sizes() {
        if let Some(id) = resolve(&path.0, names, schema)
            && mode(id) != MetricsMode::None
        {
            *out.column_sizes.entry(id).or_default() += bytes;
        }
    }
    out
}

/// A footer value in the table column's type (a file's `int` under a table's `bigint`); `None`
/// when the types do not promote, which leaves the column without that bound.
fn promote(v: &ScalarValue, ty: &IcebergType) -> Option<ScalarValue> {
    let int = match v {
        ScalarValue::Int8(n) => Some(i32::from(*n)),
        ScalarValue::Int16(n) => Some(i32::from(*n)),
        ScalarValue::Int32(n) => Some(*n),
        _ => None,
    };
    Some(match (ty, v) {
        (IcebergType::Int, _) => ScalarValue::Int32(int?),
        (IcebergType::Long, ScalarValue::Int64(n)) => ScalarValue::Int64(*n),
        (IcebergType::Long, _) => ScalarValue::Int64(i64::from(int?)),
        (IcebergType::Double, ScalarValue::Float32(f)) => ScalarValue::Float64(f64::from(*f)),
        (
            IcebergType::Timestamp | IcebergType::Timestamptz,
            ScalarValue::TimestampMicros(n) | ScalarValue::TimestampNtzMicros(n),
        ) => ScalarValue::TimestampMicros(*n),
        (
            IcebergType::Decimal { scale, .. },
            ScalarValue::Decimal128 {
                scale: file_scale, ..
            },
        ) if i64::from(*scale) != i64::from(*file_scale) => return None,
        _ => v.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_promotions_iceberg_allows_change_a_bound() {
        let long = IcebergType::Long;
        assert_eq!(
            promote(&ScalarValue::Int32(3), &long),
            Some(ScalarValue::Int64(3))
        );
        assert_eq!(
            promote(&ScalarValue::Int16(3), &IcebergType::Int),
            Some(ScalarValue::Int32(3))
        );
        assert_eq!(promote(&ScalarValue::Int64(3), &IcebergType::Int), None);
        assert_eq!(promote(&ScalarValue::Utf8("a".into()), &long), None);
        assert_eq!(
            promote(&ScalarValue::Float32(1.5), &IcebergType::Double),
            Some(ScalarValue::Float64(1.5))
        );
        let decimal = ScalarValue::Decimal128 {
            unscaled: 125,
            precision: 5,
            scale: 2,
        };
        let ty = |scale| IcebergType::Decimal {
            precision: 9,
            scale,
        };
        assert_eq!(promote(&decimal, &ty(2)), Some(decimal.clone()));
        assert_eq!(promote(&decimal, &ty(3)), None);
    }
}
