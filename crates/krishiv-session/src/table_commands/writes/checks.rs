// SPDX-License-Identifier: Apache-2.0
//! Checks and names the table writes share.

use super::*;

/// A static overwrite of a partitioned table.
pub(in crate::table_commands) struct StaticOverwrite {
    /// The directory below the table's that is replaced; `None`: the whole table.
    pub(super) under: Option<String>,
}

/// How an overwrite of the partitioned `table` with the `statics` of its `PARTITION (...)` replaces
/// (Spark 4.2.0): `None` when only the partitions written are replaced, which is a `DYNAMIC` overwrite
/// that leaves some partition column to the query. Else everything matching `statics` is replaced,
/// even by a query with no rows.
pub(super) fn static_overwrite(
    env: &QueryEnv,
    table: &CatalogTable,
    statics: &[(String, String)],
    options: Option<&BTreeMap<String, OptionValue>>,
) -> Result<Option<StaticOverwrite>, KrishivError> {
    let mut merged: BTreeMap<String, OptionValue> = table
        .options
        .iter()
        .map(|(k, v)| (k.clone(), OptionValue::from_user(k, v)))
        .collect();
    merged.extend(
        options
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.clone(), v.clone())),
    );
    let columns = &table.layout.partition_columns;
    let full_spec = statics.len() == columns.len();
    if !full_spec && crate::session::partition_overwrite_is_dynamic(&env.config, &merged)? {
        return Ok(None);
    }
    // The static columns lead, in the table's order (`insert_partition_values`).
    let (names, segments): (Vec<String>, Vec<String>) = columns
        .iter()
        .map_while(|c| statics.iter().find(|(k, _)| k == c))
        .map(|(k, v)| (k.clone(), krishiv_io::partition::partition_segment(Some(v))))
        .unzip();
    let under =
        (!names.is_empty()).then(|| krishiv_io::partition::partition_dir_name(&names, &segments));
    Ok(Some(StaticOverwrite { under }))
}

/// What a table command does to the stored table it names.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Access {
    /// Only reads it (`ANALYZE TABLE`).
    Read,
    /// Writes or changes it.
    Write,
}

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
