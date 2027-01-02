// SPDX-License-Identifier: Apache-2.0
//! The rendering against Spark's recorded answers (`rest-ddl.json`).

use std::collections::BTreeMap;

use krishiv_plan::analyzer::{FileMetadata, TableKind};
use krishiv_types::StructType;

use super::*;

const NAMES: NameRule = NameRule::Spark4;

/// The rows Spark gave for `sql`, the first time it was recorded.
fn golden(sql: &str) -> Vec<Vec<Cell>> {
    golden_at(sql, 0)
}

/// The rows Spark gave for the `n`-th record of `sql`.
fn golden_at(sql: &str, n: usize) -> Vec<Vec<Cell>> {
    let recorded: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/iceberg-1.12.0/rest-ddl.json"
    ))
    .unwrap();
    let record = recorded
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["sql"] == sql)
        .nth(n)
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
    let mut plain = table(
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
    // Recorded again after two rows were written.
    plain.info.rows = 2;
    plain.info.properties.insert(
        "current-snapshot-id".to_owned(),
        "4400329568728566326".to_owned(),
    );
    assert_eq!(
        describe_rows(&plain, true, NAMES).unwrap(),
        golden_at("DESCRIBE TABLE EXTENDED r.d2.plain", 1)
    );
    let width = StructType::new(Vec::new());
    assert_eq!(default_size(&DataType::Struct(width)), 0);
    assert_eq!(default_size(&DataType::String), 20);
}

#[test]
fn a_location_is_shown_without_its_credentials() {
    for (given, shown) in [
        ("s3://bucket/a/b", "s3://bucket/a/b"),
        ("s3://key:pw@bucket/a", "s3://bucket/a"),
        ("s3://key@bucket/a?X-Amz-Signature=sig", "s3://bucket/a"),
        ("https://h:8443/a?x=1", "https://h:8443/a"),
        ("https://h?sig=abc", "https://h"),
        ("s3://key:p/w@bucket/a", REDACTED),
        (
            "abfss://c@acct.dfs.core.windows.net/a",
            "abfss://c@acct.dfs.core.windows.net/a",
        ),
        (
            "abfss://u:pw@acct.dfs.core.windows.net/a",
            "abfss://acct.dfs.core.windows.net/a",
        ),
        ("s3://bucket/a@b/c", "s3://bucket/a@b/c"),
        ("file:/w/db", "file:/w/db"),
        ("$WAREHOUSE/db/t", "$WAREHOUSE/db/t"),
    ] {
        assert_eq!(shown_location(given), shown, "{given}");
    }
    for (key, given, shown) in [
        ("k", "v", "v"),
        ("api.token", "x", "*********(redacted)"),
        (
            "adls.auth.shared-key.account.key",
            "x",
            "*********(redacted)",
        ),
        ("gcs.credential", "x", "*********(redacted)"),
        ("s3.access-key-id", "x", "*********(redacted)"),
        ("s3.sse.key", "x", "*********(redacted)"),
        ("s3.sse.type", "custom", "custom"),
        ("write.data.path", "s3://k:pw@b/d?sig=1", "s3://b/d"),
        ("n", "a,b = c", "a,b = c"),
    ] {
        assert_eq!(shown_value(key, given), shown, "{key}={given}");
    }
    let list = shown_value("uris", "http://u:pw1@a/x,http://u:pw2@b/y");
    assert!(!list.contains("pw1") && !list.contains("pw2"), "{list}");

    let mut t = days_table();
    t.info.location = "s3://key:hidden@bucket/t?sig=hidden".to_owned();
    t.info
        .properties
        .insert("p".to_owned(), "https://u:hidden@h/p?q=hidden".to_owned());
    let described = format!("{:?}", describe_rows(&t, true, NAMES).unwrap());
    let created = create_statement(&t, NAMES).unwrap();
    let extended = extended_information(&t);
    for text in [&described, &created, &extended] {
        assert!(text.contains("s3://bucket/t"), "{text}");
        assert!(!text.contains("hidden"), "{text}");
        // The property list of `SHOW TABLE EXTENDED` has its letters apart.
        assert!(!text.contains("h, i, d, d, e, n"), "{text}");
    }
}
