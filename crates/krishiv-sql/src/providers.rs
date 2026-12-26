// SPDX-License-Identifier: Apache-2.0
//! The class names that load a built-in data source.

/// Spark 4.2.0's `DataSource.backwardCompatibilityMap` plus the canonical built-in `FileFormat` class names:
/// the fully qualified names that load a built-in source (matched exactly, as Spark does). A name outside
/// this table is looked up whole, so `org.apache.spark.sql.csv` is `DATA_SOURCE_NOT_FOUND`.
pub const PROVIDER_CLASSES: &[(&str, &str)] = &[
    ("org.apache.spark.sql.jdbc", "jdbc"),
    ("org.apache.spark.sql.jdbc.DefaultSource", "jdbc"),
    (
        "org.apache.spark.sql.execution.datasources.jdbc.DefaultSource",
        "jdbc",
    ),
    ("org.apache.spark.sql.execution.datasources.jdbc", "jdbc"),
    ("org.apache.spark.sql.json", "json"),
    ("org.apache.spark.sql.json.DefaultSource", "json"),
    ("org.apache.spark.sql.execution.datasources.json", "json"),
    (
        "org.apache.spark.sql.execution.datasources.json.DefaultSource",
        "json",
    ),
    (
        "org.apache.spark.sql.execution.datasources.json.JsonFileFormat",
        "json",
    ),
    ("org.apache.spark.sql.parquet", "parquet"),
    ("org.apache.spark.sql.parquet.DefaultSource", "parquet"),
    (
        "org.apache.spark.sql.execution.datasources.parquet",
        "parquet",
    ),
    (
        "org.apache.spark.sql.execution.datasources.parquet.DefaultSource",
        "parquet",
    ),
    (
        "org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat",
        "parquet",
    ),
    ("org.apache.spark.sql.execution.datasources.orc", "orc"),
    (
        "org.apache.spark.sql.execution.datasources.orc.DefaultSource",
        "orc",
    ),
    (
        "org.apache.spark.sql.execution.datasources.orc.OrcFileFormat",
        "orc",
    ),
    ("org.apache.spark.sql.hive.orc", "orc"),
    ("org.apache.spark.sql.hive.orc.DefaultSource", "orc"),
    (
        "org.apache.spark.sql.execution.datasources.v2.orc.OrcDataSourceV2",
        "orc",
    ),
    ("com.databricks.spark.csv", "csv"),
    (
        "org.apache.spark.sql.execution.datasources.csv.CSVFileFormat",
        "csv",
    ),
    (
        "org.apache.spark.sql.execution.datasources.text.TextFileFormat",
        "text",
    ),
    ("com.databricks.spark.xml", "xml"),
    ("org.apache.spark.ml.source.libsvm", "libsvm"),
    ("org.apache.spark.ml.source.libsvm.DefaultSource", "libsvm"),
];
