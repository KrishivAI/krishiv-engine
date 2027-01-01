// SPDX-License-Identifier: Apache-2.0
//! [`IcebergViewMetadata`] over the documents Spark 3.5.9, 4.0.0 and 4.1.0 wrote with Iceberg
//! 1.12.0 (`tests/scripts/gen_iceberg_view_goldens.py`).

use serde_json::{Value, json};

use super::*;

const GOLDENS: [&str; 3] = [
    include_str!("../../../../tests/fixtures/iceberg-1.12.0/view-spark-3.5.9.json"),
    include_str!("../../../../tests/fixtures/iceberg-1.12.0/view-spark-4.0.0.json"),
    include_str!("../../../../tests/fixtures/iceberg-1.12.0/view-spark-4.1.0.json"),
];

fn ident() -> TableIdent {
    TableIdent {
        catalog: "cat".into(),
        namespace: vec!["db".into()],
        name: "v".into(),
    }
}

/// The golden documents, with the ids the generator normalised put back.
fn documents(golden: &str) -> Vec<Value> {
    let golden: Value = serde_json::from_str(golden).unwrap();
    let mut out = Vec::new();
    for case in golden["cases"].as_array().unwrap() {
        for step in case["steps"].as_array().unwrap() {
            for doc in step["views"]
                .as_object()
                .into_iter()
                .flat_map(|v| v.values())
            {
                let mut doc = doc.clone();
                doc["view-uuid"] = json!("fa6506c3-7681-40c8-86dc-e36561f83385");
                out.push(doc);
            }
        }
    }
    out
}

fn stored(doc: Value) -> StoredView {
    IcebergViewMetadata::from_json(doc)
        .unwrap()
        .stored_view(ident())
        .unwrap()
}

/// A field of the golden document's current version.
fn current<'a>(doc: &'a Value, field: &str) -> &'a Value {
    let versions = doc["versions"].as_array().unwrap();
    let version = versions
        .iter()
        .find(|v| v["version-id"] == doc["current-version-id"])
        .unwrap();
    &version[field]
}

#[test]
fn every_document_spark_wrote_reads_back() {
    for golden in GOLDENS {
        let docs = documents(golden);
        assert!(docs.len() > 50, "only {} documents", docs.len());
        for doc in docs {
            let view = stored(doc.clone());
            let schema = doc["schemas"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["schema-id"] == *current(&doc, "schema-id"))
                .unwrap();
            let fields = schema["fields"].as_array().unwrap();
            assert_eq!(view.columns.len(), fields.len());
            for (column, field) in view.columns.iter().zip(fields) {
                assert_eq!(json!(column.name), field["name"]);
                assert_eq!(column.nullable, field["required"] == json!(false));
                assert_eq!(
                    view.column_comments.get(&column.name).map(String::as_str),
                    field["doc"].as_str()
                );
            }
            let texts: Vec<Value> = view
                .texts
                .iter()
                .map(|t| json!({"type": "sql", "sql": t.sql, "dialect": t.dialect}))
                .collect();
            assert_eq!(json!(texts), *current(&doc, "representations"));
            assert_eq!(
                view.default_catalog.as_deref(),
                current(&doc, "default-catalog").as_str()
            );
            assert_eq!(
                json!(view.default_namespace),
                *current(&doc, "default-namespace")
            );
            assert_eq!(json!(view.properties), doc["properties"]);
            assert_eq!(json!(view.location), doc["location"]);
        }
    }
}

fn one() -> Value {
    documents(GOLDENS[2]).remove(0)
}

#[test]
fn a_representation_of_another_type_is_skipped() {
    let mut doc = one();
    doc["versions"][0]["representations"]
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"type": "substrait", "plan": "x"}));
    let view = stored(doc);
    assert_eq!(view.texts.len(), 1);
    assert_eq!(view.text().unwrap().dialect, "spark");
}

#[test]
fn a_newer_format_is_refused_by_its_number() {
    let mut doc = one();
    doc["format-version"] = json!(2);
    let e = IcebergViewMetadata::from_json(doc).unwrap_err().to_string();
    assert!(e.contains("Iceberg view format version 2"), "{e}");
}

#[test]
fn a_document_without_its_current_version_is_refused() {
    let mut doc = one();
    doc["current-version-id"] = json!(9);
    let e = IcebergViewMetadata::from_json(doc).unwrap_err().to_string();
    assert!(
        e.contains("Iceberg view metadata that does not parse"),
        "{e}"
    );
}
