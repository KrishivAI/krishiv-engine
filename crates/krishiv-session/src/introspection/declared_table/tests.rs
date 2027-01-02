// SPDX-License-Identifier: Apache-2.0
//! The rendering against Spark's recorded answers (`rest-ddl.json`).

use std::collections::BTreeMap;

use krishiv_plan::analyzer::{FileMetadata, TableKind};
use krishiv_types::StructType;

use super::*;

const NAMES: NameRule = NameRule::Spark4;

/// The rows Spark gave for `sql`.
fn golden(sql: &str) -> Vec<Vec<Cell>> {
    let recorded: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/iceberg-1.12.0/rest-ddl.json"
    ))
    .unwrap();
    let record = recorded
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["sql"] == sql)
        .unwrap_or_else(|| panic!("no golden for {sql}"));
    record["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            row.as_array()
                .unwrap()
                .iter()
                .map(|c| c.as_str().map(str::to_owned))
                .collect()
        })
        .collect()
}

fn table(
    name: &str,
    columns: Vec<(&str, DataType, bool, Option<&str>)>,
    partitioning: &[(&str, &str, PartitionTransform)],
    properties: &[(&str, &str)],
) -> Described {
    let (namespace, table) = name.split_once('.').unwrap();
    let mut properties: BTreeMap<String, String> = properties
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    for (key, value) in [
        ("current-snapshot-id", "none"),
        ("format", "iceberg/parquet"),
        ("format-version", "2"),
        ("write.parquet.compression-codec", "zstd"),
    ] {
        properties.insert(key.to_owned(), value.to_owned());
    }
    let info = TableDescription {
        location: format!("$WAREHOUSE/{namespace}/{table}"),
        owner: Some("krishiv".to_owned()),
        properties,
        partitioning: partitioning
            .iter()
            .map(|(name, column, transform)| {
                PartitionField::new((*name).to_owned(), (*column).to_owned(), *transform)
            })
            .collect(),
        ..TableDescription::default()
    };
    let column_comments = columns
        .iter()
        .filter_map(|(n, _, _, c)| c.map(|c| ((*n).to_owned(), c.to_owned())))
        .collect();
    Described {
        meta: TableMeta {
            ident: TableIdent {
                catalog: "r".to_owned(),
                namespace: vec![namespace.to_owned()],
                name: table.to_owned(),
            },
            columns: columns
                .into_iter()
                .map(|(n, ty, nullable, _)| TableColumn::new(n, ty, nullable))
                .collect(),
            pin: None,
            canonical: krishiv_plan::Canonical::Current,
            kind: TableKind::Table,
            file_metadata: FileMetadata::None,
            column_comments,
        },
        info,
    }
}

fn days_table() -> Described {
    let mut t = table(
        "db.t",
        vec![
            ("id", DataType::Long, false, Some("key")),
            ("d", DataType::Date, true, None),
            ("s", DataType::String, true, None),
        ],
        &[("d_day", "d", PartitionTransform::Days)],
        &[("k", "v")],
    );
    t.info.comment = Some("tc".to_owned());
    t
}

#[test]
fn a_time_partitioned_table_is_described_as_spark_does() {
    let t = days_table();
    for (sql, extended) in [
        ("DESCRIBE TABLE r.db.t", false),
        ("DESCRIBE TABLE EXTENDED r.db.t", true),
    ] {
        assert_eq!(
            describe_rows(&t, extended, NAMES).unwrap(),
            golden(sql),
            "{sql}"
        );
    }
    assert_eq!(
        vec![vec![s(create_statement(&t, NAMES).unwrap())]],
        golden("SHOW CREATE TABLE r.db.t")
    );
    let shown = golden("SHOW TABLE EXTENDED IN r.db LIKE 't'");
    assert_eq!(Some(extended_information(&t)), shown[0][3]);
}

#[test]
fn identity_and_mixed_partitioning_are_described_as_spark_does() {
    let identity = table(
        "d2.idp",
        vec![
            ("id", DataType::Integer, true, None),
            ("region", DataType::String, true, Some("where")),
            ("d", DataType::Date, true, None),
        ],
        &[
            ("region", "region", PartitionTransform::Identity),
            ("d", "d", PartitionTransform::Identity),
        ],
        &[],
    );
    assert_eq!(
        describe_rows(&identity, false, NAMES).unwrap(),
        golden("DESCRIBE TABLE r.d2.idp")
    );
    let mixed = table(
        "d2.mixed",
        vec![
            ("id", DataType::Long, true, None),
            ("region", DataType::String, true, None),
            ("ts", DataType::Timestamp, true, None),
        ],
        &[
            ("region", "region", PartitionTransform::Identity),
            ("id_bucket", "id", PartitionTransform::Bucket(4)),
            ("region_trunc", "region", PartitionTransform::Truncate(2)),
            ("ts_month", "ts", PartitionTransform::Months),
        ],
        &[],
    );
    assert_eq!(
        describe_rows(&mixed, false, NAMES).unwrap(),
        golden("DESCRIBE TABLE r.d2.mixed")
    );
    assert_eq!(
        vec![vec![s(create_statement(&mixed, NAMES).unwrap())]],
        golden("SHOW CREATE TABLE r.d2.mixed")
    );
}

#[test]
fn an_unpartitioned_table_and_its_size_estimate() {
    let plain = table(
        "d2.plain",
        vec![
            ("id", DataType::Integer, true, None),
            ("s", DataType::String, true, None),
        ],
        &[],
        &[],
    );
    assert_eq!(
        vec![vec![s(create_statement(&plain, NAMES).unwrap())]],
        golden("SHOW CREATE TABLE r.d2.plain")
    );
    assert_eq!(
        describe_rows(&plain, true, NAMES).unwrap(),
        golden("DESCRIBE TABLE EXTENDED r.d2.plain")
    );
    let width = StructType::new(Vec::new());
    assert_eq!(default_size(&DataType::Struct(width)), 0);
    assert_eq!(default_size(&DataType::String), 20);
}
