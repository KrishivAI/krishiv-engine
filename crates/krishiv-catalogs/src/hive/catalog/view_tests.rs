// SPDX-License-Identifier: Apache-2.0
//! The views of `tests/fixtures/spark-{4.2.0,3.5.9}/hive-views.json` (what Spark and Hive store) as Krishiv takes them.

use std::path::PathBuf;

use krishiv_common::error::ErrorClass;
use serde_json::Value;

use super::super::types::StorageDescriptor;
use super::*;

const VERSIONS: [&str; 2] = ["4.2.0", "3.5.9"];

fn cases(version: &str) -> serde_json::Map<String, Value> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../tests/fixtures/spark-{version}/hive-views.json"
    ));
    let mut all: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    match all["cases"].take() {
        Value::Object(mut cases) => {
            // Those whose `CREATE VIEW` failed hold no view.
            cases.retain(|_, c| c.get("metastore").is_some());
            cases
        }
        other => panic!("cases: {other}"),
    }
}

fn table(name: &str, m: &Value) -> Table {
    let text = |v: &Value| v.as_str().map(str::to_owned);
    let column = |c: &Value| FieldSchema {
        name: text(&c[0]).unwrap(),
        type_name: text(&c[1]).unwrap(),
        comment: text(&c[2]),
    };
    Table {
        table_name: name.to_owned(),
        db_name: text(&m["database"]).unwrap(),
        sd: Some(StorageDescriptor {
            cols: m["columns"]
                .as_array()
                .unwrap()
                .iter()
                .map(column)
                .collect(),
            ..StorageDescriptor::default()
        }),
        parameters: m["parameters"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), text(v).unwrap()))
            .collect(),
        view_original_text: text(&m["original_text"]),
        view_expanded_text: text(&m["expanded_text"]),
        table_type: text(&m["table_type"]),
        ..Table::default()
    }
}

fn load(name: &str, case: &Value) -> Result<MetastoreView, ErrorClass> {
    convert_view("hms", name, table(name, &case["metastore"]), 100).map_err(|e| match e {
        Converted::Error(e) => e.error_class(),
        Converted::Columns(n) => panic!("{name}: {n} columns"),
    })
}

#[test]
fn every_view_spark_reads_has_sparks_schema() {
    for version in VERSIONS {
        let mut read = 0;
        for (name, case) in cases(version) {
            let answer = &case["queries"][0];
            let Some(schema) = answer["schema"].as_array() else {
                continue;
            };
            let view = load(&name, &case).unwrap_or_else(|e| panic!("{version} {name}: {e:?}"));
            let ours: Vec<_> = view
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.data_type.simple_string()))
                .collect();
            let spark: Vec<_> = schema
                .iter()
                .map(|c| {
                    // The recorded text says nothing of the nullability inside a nested type.
                    let data_type = parse_data_type(c[1].as_str().unwrap()).unwrap();
                    (c[0].as_str().unwrap().to_owned(), data_type.simple_string())
                })
                .collect();
            assert_eq!(ours, spark, "{version} {name}");
            assert_eq!(
                Some(view.sql.as_str()),
                case["metastore"]["expanded_text"].as_str()
            );
            read += 1;
        }
        // Every case of the fixture that has an answer with a schema.
        let answered = if version.starts_with("3.5") { 30 } else { 36 };
        assert_eq!(read, answered, "{version}");
    }
}

#[test]
fn a_text_resolves_where_its_writer_said() {
    for version in VERSIONS {
        let cases = cases(version);
        let namespace = |name: &str| load(name, &cases[name]).unwrap().default_namespace;
        assert_eq!(namespace("plain"), ["d1"], "{version}");
        assert_eq!(namespace("other_database"), ["d2"]);
        assert_eq!(namespace("version_1"), ["d2"]);
        for none in [
            "no_properties",
            "no_namespace",
            "hive_plain",
            "hive_unqualified",
        ] {
            assert!(namespace(none).is_empty(), "{version} {none}");
        }
        let catalog = |name: &str| load(name, &cases[name]).unwrap().default_catalog;
        assert_eq!(catalog("plain"), None);
        assert_eq!(catalog("unknown_catalog").as_deref(), Some("nowhere"));
    }
}

#[test]
fn the_query_columns_are_the_stored_names_or_the_views_own() {
    let cases = cases("4.2.0");
    let view = |name: &str| load(name, &cases[name]).unwrap();
    assert_eq!(view("renamed").query_columns, ["id", "amt"]);
    assert_eq!(view("renamed").columns[0].name, "Key");
    assert_eq!(view("renamed").column_comments["Key"], "the key");
    assert_eq!(view("no_output_names").query_columns, ["a", "b"]);
    assert_eq!(view("hive_aliased").query_columns, ["k", "n"]);
    // Hive's own columns are in lower case; Spark's property keeps the case.
    assert_eq!(view("plain").columns[1].name, "Name");
    assert_eq!(view("no_spark_schema").columns[1].name, "name");
}

#[test]
fn settings_and_the_schema_mode_are_kept() {
    let cases = cases("4.2.0");
    let view = |name: &str| load(name, &cases[name]).unwrap();
    assert_eq!(view("ansi_off").settings["spark.sql.ansi.enabled"], "false");
    assert_eq!(view("ansi_on").settings["spark.sql.ansi.enabled"], "true");
    assert!(view("no_settings").settings.is_empty());
    assert_eq!(
        view("schema_type_evolution").schema_mode.as_deref(),
        Some("TYPE EVOLUTION")
    );
    assert_eq!(view("no_schema_mode").schema_mode, None);
}

#[test]
fn a_view_that_contradicts_itself_or_is_in_another_dialect_is_refused() {
    for version in VERSIONS {
        let cases = cases(version);
        let class = |name: &str| load(name, &cases[name]).unwrap_err();
        for name in ["too_few_names", "bad_name_count", "no_expanded_text"] {
            assert_eq!(class(name), ErrorClass::KrishivCatalogFailure, "{name}");
        }
        assert_eq!(class("presto"), ErrorClass::KrishivUnsupportedFeature);
    }
}
