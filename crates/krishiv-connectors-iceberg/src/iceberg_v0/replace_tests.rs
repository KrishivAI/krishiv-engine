// SPDX-License-Identifier: Apache-2.0
//! `Replacement` against the commits Spark 4.1 with Iceberg 1.12 sent to a REST catalog
//! (`tests/fixtures/iceberg-1.12.0/rest-replace.json`), replayed statement by statement, and
//! the definitions it refuses.

use std::collections::BTreeMap;
use std::sync::Arc;

use iceberg::TableUpdate;
use iceberg::spec::{FormatVersion, TableMetadata, Transform};
use krishiv_types::{ArrayType, DataType, MapType, StructField, StructType};
use serde_json::Value;

use super::new_table::{TableDefinition, new_metadata};
use super::replace::{Replacement, locally_named};

const NAME: &str = "r.db.t";
const LOCATION: &str = "file:$WAREHOUSE/db/t";

fn field(name: &str, ty: DataType, nullable: bool) -> StructField {
    StructField::new(name, ty, nullable)
}

fn columns(fields: &[(&str, DataType)]) -> StructType {
    StructType::new(
        fields
            .iter()
            .map(|(name, ty)| field(name, ty.clone(), true)),
    )
}

fn row(fields: &[(&str, DataType)]) -> DataType {
    DataType::Struct(columns(fields))
}

fn definition<'a>(
    location: &'a str,
    columns: &'a StructType,
    partition: &'a [String],
    properties: &[(&str, &str)],
) -> TableDefinition<'a> {
    TableDefinition::new(location, columns)
        .partitioned_by(partition)
        .with_properties(
            properties
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect::<BTreeMap<_, _>>(),
        )
}

fn created(columns: &StructType, partition: &[&str], properties: &[(&str, &str)]) -> TableMetadata {
    let partition: Vec<String> = partition.iter().map(|&p| p.to_owned()).collect();
    new_metadata(NAME, definition(LOCATION, columns, &partition, properties)).unwrap()
}

fn replace(
    base: &TableMetadata,
    location: Option<&str>,
    columns: &StructType,
    partition: &[&str],
    properties: &[(&str, &str)],
) -> Result<Replacement, krishiv_common::error::KrishivError> {
    let partition: Vec<String> = partition.iter().map(|&p| p.to_owned()).collect();
    let location = location.unwrap_or(base.location());
    Replacement::of(
        NAME,
        base,
        definition(location, columns, &partition, properties),
    )
}

/// The body of the last request of the recorded statement `index`, which starts with `sql`.
fn recorded(index: usize, sql: &str) -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/iceberg-1.12.0/rest-replace.json"
    );
    let all: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let statement = &all[index];
    let text = statement["sql"].as_str().unwrap();
    assert!(text.starts_with(sql), "statement {index} is {text}");
    statement["requests"].as_array().unwrap().last().unwrap()["body"].clone()
}

fn is_snapshot(update: &Value) -> bool {
    matches!(
        update["action"].as_str(),
        Some("add-snapshot" | "set-snapshot-ref")
    )
}

fn sorted(values: impl IntoIterator<Item = Value>) -> Vec<String> {
    let mut texts: Vec<String> = values.into_iter().map(|v| v.to_string()).collect();
    texts.sort();
    texts
}

/// `made` sends what the recording has, but for the snapshot, which the write adds, and the
/// `owner`, which the catalog adds.
#[track_caller]
fn same_commit(base: &TableMetadata, made: &Replacement, recorded: &Value) {
    let uuid = base.uuid().to_string();
    let requirements = recorded["requirements"].as_array().unwrap().iter();
    let requirements =
        requirements.map(|r| serde_json::from_str(&r.to_string().replace("$UUID", &uuid)).unwrap());
    assert_eq!(sorted(made.requirements().unwrap()), sorted(requirements));
    let updates = recorded["updates"].as_array().unwrap().iter();
    let updates = updates.filter(|u| !is_snapshot(u)).cloned().map(|mut u| {
        if let Some(properties) = u.get_mut("updates").and_then(Value::as_object_mut) {
            properties.remove("owner");
        }
        u
    });
    assert_eq!(sorted(made.updates().unwrap()), sorted(updates));
}

/// `metadata` with the snapshot of a recorded commit.
fn with_snapshot(metadata: &TableMetadata, recorded: &Value) -> TableMetadata {
    let mut builder = metadata.clone().into_builder(None);
    for update in recorded["updates"].as_array().unwrap() {
        if !is_snapshot(update) {
            continue;
        }
        let mut update = update.clone();
        if let Some(snapshot) = update["snapshot"].as_object_mut() {
            let now = metadata.last_updated_ms() + 1;
            snapshot.insert("timestamp-ms".to_owned(), now.into());
        }
        let update: TableUpdate = serde_json::from_value(update).unwrap();
        builder = update.apply(builder).unwrap();
    }
    builder.build().unwrap().metadata
}

/// The metadata survives a round trip through its JSON form, which the catalogs store.
fn reread(made: &Replacement) -> TableMetadata {
    let read: TableMetadata = serde_json::from_value(made.metadata().unwrap()).unwrap();
    assert_eq!(read, made.metadata);
    read
}

#[test]
fn a_table_replaced_again_and_again_sends_sparks_commits() {
    let first = StructType::new(vec![
        field("id", DataType::Long, false),
        field("s", DataType::String, true),
    ]);
    let base = created(&first, &["s"], &[("k", "v"), ("old", "1")]);
    let base = with_snapshot(&base, &recorded(6, "INSERT INTO r.db.t"));
    assert!(base.current_snapshot().is_some());

    // Other columns, order and partitioning.
    let w = row(&[("a", DataType::Integer), ("b", DataType::String)]);
    let second = columns(&[("s", DataType::String), ("id", DataType::Long), ("w", w)]);
    let made = replace(&base, None, &second, &["id"], &[("k", "v2")]).unwrap();
    same_commit(
        &base,
        &made,
        &recorded(7, "CREATE OR REPLACE TABLE r.db.t ("),
    );
    let table = reread(&made);
    assert_eq!(table.uuid(), base.uuid());
    assert!(table.current_snapshot().is_none());
    assert_eq!(table.snapshots().count(), 1, "the history stays");
    assert_eq!(table.last_column_id(), 5);
    assert_eq!(table.properties()["k"], "v2");
    assert_eq!(table.properties()["old"], "1");

    // AS SELECT: a struct that shares one field with the old one, no partitioning.
    let table = with_snapshot(&table, &recorded(9, "INSERT INTO r.db.t"));
    let w = row(&[("b", DataType::String), ("c", DataType::Integer)]);
    let third = columns(&[("id", DataType::Long), ("w", w)]);
    let made = replace(&table, None, &third, &[], &[]).unwrap();
    let body = recorded(10, "REPLACE TABLE r.db.t USING iceberg AS SELECT");
    same_commit(&table, &made, &body);
    let table = with_snapshot(&reread(&made), &body);
    assert!(table.default_partition_spec().is_unpartitioned());

    // A partition spec the table had before.
    let fourth = columns(&[("id", DataType::Long)]);
    let made = replace(&table, None, &fourth, &["id"], &[]).unwrap();
    let body = recorded(13, "REPLACE TABLE r.db.t USING iceberg PARTITIONED BY (id)");
    same_commit(&table, &made, &body);
    let table = with_snapshot(&reread(&made), &body);

    let fifth = columns(&[("id", DataType::Long), ("n", DataType::Long)]);
    let made = replace(&table, None, &fifth, &[], &[]).unwrap();
    let body = recorded(15, "CREATE OR REPLACE TABLE r.db.t AS SELECT id, id + 1");
    same_commit(&table, &made, &body);
    reread(&made);
}

#[test]
fn an_equal_schema_and_spec_are_reused_and_the_location_and_version_follow_the_statement() {
    let id = columns(&[("id", DataType::Integer)]);
    let base = with_snapshot(
        &created(&id, &[], &[]),
        &recorded(16, "CREATE OR REPLACE TABLE r.db.fresh"),
    );

    let made = replace(&base, None, &id, &[], &[]).unwrap();
    let body = recorded(
        18,
        "CREATE OR REPLACE TABLE r.db.fresh USING iceberg AS SELECT id + 1",
    );
    same_commit(&base, &made, &body);
    assert_eq!(made.requirements.len(), 1, "only the table's UUID");
    let table = with_snapshot(&reread(&made), &body);

    let parquet = [("write.format.default", "parquet")];
    let made = replace(&table, None, &id, &[], &parquet).unwrap();
    let body = recorded(20, "REPLACE TABLE r.db.fresh USING parquet");
    same_commit(&table, &made, &body);
    let table = with_snapshot(&reread(&made), &body);

    let required = StructType::new(vec![field("id", DataType::Integer, false)]);
    let elsewhere = Some("file:$WAREHOUSE/elsewhere");
    let made = replace(&table, elsewhere, &required, &[], &[]).unwrap();
    same_commit(
        &table,
        &made,
        &recorded(24, "CREATE OR REPLACE TABLE r.db.fresh (id INT NOT NULL)"),
    );
    let table = reread(&made);
    assert_eq!(table.location(), "file:$WAREHOUSE/elsewhere");

    let made = replace(&table, None, &id, &[], &[("format-version", "3")]).unwrap();
    same_commit(
        &table,
        &made,
        &recorded(25, "CREATE OR REPLACE TABLE r.db.fresh (id INT)"),
    );
    let table = reread(&made);
    assert_eq!(table.format_version(), FormatVersion::V3);

    // The version is only ever raised, and one the statement leaves out stays.
    let made = replace(&table, None, &id, &[], &[]).unwrap();
    assert_eq!(made.metadata.format_version(), FormatVersion::V3);
    let e = replace(&table, None, &id, &[], &[("format-version", "2")]).unwrap_err();
    assert!(e.to_string().contains("format version"), "{e}");
}

#[test]
fn a_format_1_table_keeps_its_old_partition_fields_as_void() {
    let two = columns(&[("id", DataType::Integer), ("p", DataType::Integer)]);
    let base = created(&two, &["p"], &[("format-version", "1")]);
    let made = replace(&base, None, &two, &["id"], &[]).unwrap();
    same_commit(&base, &made, &recorded(27, "REPLACE TABLE r.db.v1"));
    let table = reread(&made);
    let fields: Vec<_> = table
        .default_partition_spec()
        .fields()
        .iter()
        .map(|f| (f.field_id, f.source_id, f.transform))
        .collect();
    assert_eq!(
        fields,
        [(1000, 2, Transform::Void), (1001, 1, Transform::Identity)]
    );

    // A metastore swap applies the updates in this process.
    let mut builder = base.clone().into_builder(None);
    for update in made.updates {
        builder = locally_named(update).apply(builder).unwrap();
    }
    builder.build().unwrap();

    // The same partitioning again keeps the spec.
    let made = replace(&base, None, &two, &["p"], &[]).unwrap();
    assert_eq!(made.metadata.default_partition_spec_id(), 0);

    // The dropped field's source column must stay: format 1 finds the values by position.
    let one = columns(&[("id", DataType::Integer)]);
    let e = replace(&base, None, &one, &["id"], &[]).unwrap_err();
    assert!(e.to_string().contains("partition field p"), "{e}");
}

#[test]
fn nested_columns_keep_the_ids_of_their_full_names() {
    let item = |last: &str| row(&[("a", DataType::Integer), (last, DataType::Integer)]);
    let both = |last: &str| {
        columns(&[
            (
                "l",
                DataType::Array(Arc::new(ArrayType::new(item(last), true))),
            ),
            (
                "m",
                DataType::Map(Arc::new(MapType::new(DataType::String, item(last), true))),
            ),
        ])
    };
    let base = created(&both("b"), &[], &[]);
    let made = replace(&base, None, &both("c"), &[], &[]).unwrap();
    let id = |table: &TableMetadata, name: &str| table.current_schema().field_id_by_name(name);
    for kept in [
        "l",
        "l.element",
        "l.element.a",
        "m",
        "m.key",
        "m.value",
        "m.value.a",
    ] {
        assert!(id(&base, kept).is_some(), "{kept}");
        assert_eq!(id(&made.metadata, kept), id(&base, kept), "{kept}");
    }
    let last = base.last_column_id();
    assert_eq!(id(&made.metadata, "l.element.c"), Some(last + 1));
    assert_eq!(id(&made.metadata, "m.value.c"), Some(last + 2));
}
