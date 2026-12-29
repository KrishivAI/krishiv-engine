// SPDX-License-Identifier: Apache-2.0
//! Helpers of the writes: type checks, the names Spark prints, the writer of a table and
//! delta-spark's column checks of a `writeTo` overwrite.

use super::*;
#[cfg(feature = "delta")]
use krishiv_common::error::{
    DeltaMetadataMismatch, DeltaNonPartitionColumnAbsent, DeltaPartitionColumnNotFound,
};

/// Whether an Arrow type is or contains a map (which the bucket hash cannot take).
pub(super) fn arrow_type_has_map(t: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as T;
    match t {
        T::Map(..) => true,
        T::List(f) | T::LargeList(f) | T::FixedSizeList(f, _) => arrow_type_has_map(f.data_type()),
        T::Struct(fs) => fs.iter().any(|f| arrow_type_has_map(f.data_type())),
        _ => false,
    }
}

/// Whether the write's sort can order a column of this type (the rule of the sort operator,
/// `orderable` in `operators/sort/keys.rs`: a struct or array of sortable parts can, a map cannot).
pub(super) fn sortable_type(t: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as T;
    match t {
        T::Dictionary(_, values) => {
            !matches!(**values, T::Float32 | T::Float64) && sortable_type(values)
        }
        T::Struct(fields) => fields.iter().all(|f| sortable_type(f.data_type())),
        T::List(f) | T::LargeList(f) => sortable_type(f.data_type()),
        T::Float16
        | T::Interval(
            arrow_schema::IntervalUnit::DayTime | arrow_schema::IntervalUnit::MonthDayNano,
        )
        | T::ListView(_)
        | T::LargeListView(_)
        | T::FixedSizeList(..)
        | T::Map(..)
        | T::Union(..)
        | T::RunEndEncoded(..) => false,
        _ => true,
    }
}

/// The class name Spark's `_LEGACY_ERROR_TEMP_1159` prints for a provider (observed on Spark 4.3.0:
/// `ParquetDataSourceV2`, `JsonDataSourceV2`); a provider without a known class prints as written.
pub(super) fn datasource_class(provider: &str) -> String {
    match provider.to_ascii_lowercase().as_str() {
        "parquet" => "ParquetDataSourceV2".to_owned(),
        "json" => "JsonDataSourceV2".to_owned(),
        "csv" => "CSVDataSourceV2".to_owned(),
        "orc" => "OrcDataSourceV2".to_owned(),
        "text" => "TextDataSourceV2".to_owned(),
        "avro" => "AvroFileFormat".to_owned(),
        "delta" => "DeltaDataSource".to_owned(),
        _ => provider.to_owned(),
    }
}

/// The table's name as Spark prints it in `_LEGACY_ERROR_TEMP` parameters (`unquotedString`).
pub(super) fn spark_name(name: &TableName) -> String {
    format!("spark_catalog.{}.{}", name.namespace, name.name)
}

/// The writer of `df` into `table` with `mode` and the write's own idempotency `key` (never the stored options'); into a bucketed table each row goes to its bucket's file.
pub(super) fn table_writer(
    table: &CatalogTable,
    df: &DataFrame,
    mode: &str,
    key: Option<&str>,
) -> Result<crate::dataframe::DataFrameWriter, KrishivError> {
    let mut writer = df.write().format(&table.provider).mode(mode);
    if let Some(bucket) = &table.layout.bucket {
        writer = writer.for_table_bucket(bucket);
    }
    if table.is_partitioned() {
        writer = writer.partition_by(&table.layout.partition_columns);
    }
    for (k, v) in &table.options {
        // A key stored before this rule would deduplicate every later write.
        if k.eq_ignore_ascii_case(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION) {
            continue;
        }
        writer = writer.option(k, v);
    }
    if let Some(key) = key {
        writer = writer.option(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION, key);
    }
    // The options of a file-backed temporary view are its creator's, asked about like any write's.
    if table.namespace.is_empty() {
        return Ok(writer);
    }
    // Stored when an admin (or a `Manage` holder) created or altered the table: not asked again.
    Ok(writer.options_are_the_tables())
}

/// delta-spark's checks of the columns of a `writeTo(..)` overwrite, before Spark's: no column
/// the table lacks, every partition column, and at least one other column
/// (`OVERWRITE-PARTITIONS.json`).
#[cfg(feature = "delta")]
pub(super) fn delta_v2_columns(
    table: &CatalogTable,
    data: &arrow_schema::Schema,
) -> Result<(), KrishivError> {
    let is_in = |names: &[&str], name: &str| names.iter().any(|n| n.eq_ignore_ascii_case(name));
    let names: Vec<&str> = data.fields().iter().map(|f| f.name().as_str()).collect();
    let columns: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
    if names.iter().any(|n| !is_in(&columns, n)) {
        return Err(DeltaMetadataMismatch {}.into());
    }
    let partitions: Vec<&str> = table
        .layout
        .partition_columns
        .iter()
        .map(String::as_str)
        .collect();
    if let Some(missing) = partitions.iter().find(|p| !is_in(&names, p)) {
        return Err(DeltaPartitionColumnNotFound {
            column_name: format!("`{missing}`"),
            schema_map: names.join(", "),
        }
        .into());
    }
    if !partitions.is_empty() && names.iter().all(|n| is_in(&partitions, n)) {
        return Err(DeltaNonPartitionColumnAbsent {
            details: String::new(),
        }
        .into());
    }
    Ok(())
}
