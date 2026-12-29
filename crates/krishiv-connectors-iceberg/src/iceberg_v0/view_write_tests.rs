// SPDX-License-Identifier: Apache-2.0
//! [`ViewDocument`] against the documents Spark 3.5.9, 4.0.0 and 4.1.0 wrote with Iceberg 1.12.0
//! (`tests/scripts/gen_iceberg_view_goldens.py`), statement by statement.

use krishiv_plan::analyzer::{TableColumn, ViewText};
use krishiv_types::{ArrayType, DataType, StructField, StructType};
use serde_json::{Value, json};

use super::*;

const GOLDENS: [&str; 3] = [
    include_str!("../../../../tests/fixtures/iceberg-1.12.0/view-spark-3.5.9.json"),
    include_str!("../../../../tests/fixtures/iceberg-1.12.0/view-spark-4.0.0.json"),
    include_str!("../../../../tests/fixtures/iceberg-1.12.0/view-spark-4.1.0.json"),
];
const UUID: &str = "fa6506c3-7681-40c8-86dc-e36561f83385";

fn ident() -> TableIdent {
    TableIdent {
        catalog: "cat".into(),
        namespace: vec!["db".into()],
        name: "v".into(),
    }
}

/// The documents of `db.v` after each step of the golden case `id` that left one.
fn steps(golden: &str, id: &str) -> Vec<Value> {
    let golden: Value = serde_json::from_str(golden).unwrap();
    let cases = golden["cases"].as_array().unwrap();
    let case = cases.iter().find(|c| c["id"] == id).unwrap();
    let docs = case["steps"].as_array().unwrap().iter();
    docs.filter_map(|s| s.get("views")?.get("db.v"))
        .map(|doc| {
            let mut doc = doc.clone();
            doc["view-uuid"] = json!(UUID);
            doc
        })
        .collect()
}

/// The document with the uuid and the times the generator normalises.
fn normal(doc: &ViewDocument) -> Value {
    let mut doc = doc.json().clone();
    doc["view-uuid"] = json!(UUID);
    for list in ["versions", "version-log"] {
        for entry in doc[list].as_array_mut().unwrap() {
            entry["timestamp-ms"] = json!(0);
        }
    }
    doc
}

fn strings(map: &Value) -> BTreeMap<String, String> {
    serde_json::from_value(map.clone()).unwrap()
}

/// The draft that makes the current version of `doc`.
fn draft_of(doc: &Value) -> ViewDraft {
    let stored = IcebergViewMetadata::from_json(doc.clone())
        .unwrap()
        .stored_view(ident())
        .unwrap();
    let versions = doc["versions"].as_array().unwrap();
    let version = versions
        .iter()
        .find(|v| v["version-id"] == doc["current-version-id"])
        .unwrap();
    let text = &version["representations"][0];
    let mut draft = ViewDraft::new(
        stored.columns.clone(),
        ViewText {
            sql: text["sql"].as_str().unwrap().into(),
            dialect: text["dialect"].as_str().unwrap().into(),
        },
    );
    draft.column_comments = stored.column_comments;
    draft.default_catalog = version["default-catalog"].as_str().map(str::to_owned);
    draft.default_namespace = serde_json::from_value(version["default-namespace"].clone()).unwrap();
    draft.summary = strings(&version["summary"]);
    draft
}

fn loaded(doc: &Value) -> ViewDocument {
    ViewDocument::from_json(&ident(), doc.clone()).unwrap()
}

/// A one-column view `SELECT <n> AS x`.
fn select(n: i32) -> ViewDraft {
    ViewDraft::new(
        vec![TableColumn::new("x", DataType::Integer, false)],
        ViewText {
            sql: format!("SELECT {n} AS x"),
            dialect: "spark".into(),
        },
    )
}

fn versions(doc: &ViewDocument) -> (i64, Vec<i64>, Vec<i64>) {
    let ids = |list: &str| {
        let list = doc.json()[list].as_array().unwrap();
        list.iter()
            .map(|e| e["version-id"].as_i64().unwrap())
            .collect()
    };
    let current = doc.json()["current-version-id"].as_i64().unwrap();
    (current, ids("versions"), ids("version-log"))
}

#[test]
fn a_new_view_is_the_document_spark_writes() {
    for golden in GOLDENS {
        for case in ["replace", "replace_history", "create_nested_types"] {
            let wanted = steps(golden, case).remove(0);
            let mut draft = draft_of(&wanted);
            draft.create_properties = strings(&wanted["properties"]);
            let location = wanted["location"].as_str().unwrap();
            let made = ViewDocument::create(&ident(), &draft, location, 7).unwrap();
            assert_eq!(normal(&made), wanted, "{case}");
        }
    }
}

#[test]
fn a_replaced_view_is_the_document_spark_writes() {
    for golden in GOLDENS {
        for case in [
            "replace",
            "replace_identical",
            "replace_back_to_old_version",
            "replace_keeps_properties",
            "replace_history",
            "dialect_replace_allowed",
        ] {
            let docs = steps(golden, case);
            assert!(docs.len() > 1, "{case}");
            for pair in docs.windows(2) {
                let (before, after) = (&pair[0], &pair[1]);
                let (old, new) = (
                    strings(&before["properties"]),
                    strings(&after["properties"]),
                );
                let set: BTreeMap<_, _> = new
                    .into_iter()
                    .filter(|(k, v)| old.get(k) != Some(v))
                    .collect();
                let base = loaded(before);
                let next = if before["versions"] == after["versions"]
                    && before["version-log"] == after["version-log"]
                {
                    base.with_properties(&set, &[]).unwrap()
                } else {
                    let mut draft = draft_of(after);
                    draft.properties = set;
                    base.replace(&draft, 7).unwrap()
                };
                assert_eq!(normal(&next), *after, "{case}");
            }
        }
    }
}

#[test]
fn the_history_size_is_a_positive_number() {
    let view = ViewDocument::create(&ident(), &select(1), "s3://b/v/", 1).unwrap();
    assert_eq!(view.json()["location"], "s3://b/v");
    for (value, text) in [
        (
            "0",
            "version.history.num-entries must be positive but was 0",
        ),
        ("ten", "For input string: \"ten\""),
    ] {
        let set = BTreeMap::from([(HISTORY_SIZE.to_owned(), value.to_owned())]);
        let error = view.with_properties(&set, &[]).unwrap_err().to_string();
        assert!(error.contains(text), "{error}");
        assert!(error.contains("cat.db.v"), "{error}");
    }
}

#[test]
fn old_versions_expire_but_never_the_current_one() {
    let mut view = ViewDocument::create(&ident(), &select(1), "s3://b/v", 1).unwrap();
    for n in 2..=12 {
        view = view.replace(&select(n), i64::from(n)).unwrap();
    }
    let (current, kept, log) = versions(&view);
    assert_eq!(current, 12);
    assert_eq!(kept, (3..=12).rev().collect::<Vec<_>>());
    assert_eq!(log, (3..=12).collect::<Vec<_>>());

    // Version 3 becomes current again and outlives the newer ones; the log keeps what follows
    // the last entry of a dropped version.
    let view = view.replace(&select(3), 20).unwrap();
    let set = BTreeMap::from([(HISTORY_SIZE.to_owned(), "2".to_owned())]);
    let view = view.with_properties(&set, &[]).unwrap();
    assert_eq!(versions(&view), (3, vec![3, 12], vec![12, 3]));
}

#[test]
fn a_new_version_is_never_older_than_the_log() {
    let view = ViewDocument::create(&ident(), &select(1), "s3://b/v", 100).unwrap();
    let view = view.replace(&select(2), 50).unwrap();
    assert_eq!(view.json()["version-log"][1]["timestamp-ms"], 100);
}

#[test]
fn a_lost_dialect_is_refused() {
    let before = steps(GOLDENS[2], "dialect_replace_loses").remove(0);
    let error = loaded(&before).replace(&select(1), 1).unwrap_err();
    let error = error.to_string();
    assert!(
        error.contains(
            "Cannot replace view due to loss of view dialects \
             (replace.drop-dialect.allowed=false):\n\
             Previous dialects: [trino]\nNew dialects: [spark]"
        ),
        "{error}"
    );
}

#[test]
fn removed_properties_go_and_unknown_ones_are_skipped() {
    let mut draft = select(1);
    draft.properties = BTreeMap::from([("a".into(), "1".into()), ("b".into(), "2".into())]);
    let base = ViewDocument::create(&ident(), &draft, "s3://b/v", 1).unwrap();
    let set = BTreeMap::from([("c".to_owned(), "3".to_owned())]);
    let next = base
        .with_properties(&set, &["a".into(), "missing".into()])
        .unwrap();
    assert_eq!(next.json()["properties"], json!({"b": "2", "c": "3"}));
    assert_eq!(
        next.updates_since(&base).unwrap(),
        [
            json!({"action": "set-properties", "updates": {"c": "3"}}),
            json!({"action": "remove-properties", "removals": ["a"]}),
        ]
    );
    assert!(base.updates_since(&base).unwrap().is_empty());
}

#[test]
fn a_document_without_properties_has_none() {
    let written = ViewDocument::create(&ident(), &select(1), "s3://b/v", 1).unwrap();
    let mut doc = written.json().clone();
    doc.as_object_mut().unwrap().remove("properties");
    let base = ViewDocument::from_json(&ident(), doc).unwrap();
    assert!(base.updates_since(&base).unwrap().is_empty());
}

#[test]
fn a_replace_is_sent_as_updates() {
    let base = ViewDocument::create(&ident(), &select(1), "s3://b/v", 1).unwrap();
    // The same schema: the version names it by its id.
    let same = base.replace(&select(2), 2).unwrap();
    let updates = same.updates_since(&base).unwrap();
    assert_eq!(updates.len(), 2, "{updates:?}");
    assert_eq!(updates[0]["action"], "add-view-version");
    assert_eq!(updates[0]["view-version"]["schema-id"], 0);
    assert_eq!(updates[1]["view-version-id"], -1);

    let mut draft = select(3);
    let point = StructType::new(vec![
        StructField::new("x", DataType::Integer, true),
        StructField::new(
            "y",
            DataType::Array(ArrayType::new(DataType::String, true).into()),
            true,
        ),
    ]);
    draft.columns = vec![TableColumn::new("p", DataType::Struct(point), true)];
    draft.location = Some("s3://b/w/".into());
    let other = base.replace(&draft, 3).unwrap();
    let updates = other.updates_since(&base).unwrap();
    let actions: Vec<&str> = updates
        .iter()
        .map(|u| u["action"].as_str().unwrap())
        .collect();
    assert_eq!(
        actions,
        [
            "set-location",
            "add-schema",
            "add-view-version",
            "set-current-view-version"
        ]
    );
    assert_eq!(updates[0]["location"], "s3://b/w");
    assert_eq!(updates[1]["last-column-id"], 3);
    assert_eq!(updates[2]["view-version"]["schema-id"], -1);

    // Back to a version the server has: its id, and nothing added.
    let back = same.replace(&select(1), 4).unwrap();
    assert_eq!(
        back.updates_since(&same).unwrap(),
        [json!({"action": "set-current-view-version", "view-version-id": 1})]
    );
}

#[test]
fn a_create_request_has_the_view_once() {
    let mut draft = select(1);
    draft.create_properties = BTreeMap::from([("k".into(), "v".into())]);
    let view = ViewDocument::create(&ident(), &draft, "s3://b/v", 1).unwrap();
    let request = view.create_request("v", Some("s3://b/v")).unwrap();
    assert_eq!(request["name"], "v");
    assert_eq!(request["location"], "s3://b/v");
    assert_eq!(request["properties"], json!({"k": "v"}));
    assert_eq!(request["schema"]["fields"][0]["name"], "x");
    assert_eq!(request["view-version"]["version-id"], 1);
    let unplaced = view.create_request("v", None).unwrap();
    assert!(unplaced.get("location").is_none());
}

#[test]
fn a_created_view_is_recognised_under_the_servers_own_uuid() {
    let mut draft = select(1);
    draft.create_properties = BTreeMap::from([("k".into(), "v".into())]);
    let sent = ViewDocument::create(&ident(), &draft, "", 1).unwrap();
    let mut doc = sent.json().clone();
    doc["view-uuid"] = json!("5fd1c5a1-6b1c-4a3e-9d2f-0a4b8a1f6d10");
    doc["location"] = json!("s3://b/chosen");
    doc["properties"]["added"] = json!("by the server");
    let there = ViewDocument::from_json(&ident(), doc).unwrap();
    assert!(there.created_from(&sent, None));
    assert!(there.created_from(&sent, Some("s3://b/chosen")));
    assert!(!there.created_from(&sent, Some("s3://b/other")));
    let later = ViewDocument::create(&ident(), &draft, "", 2).unwrap();
    assert!(!there.created_from(&later, None));
    let other = ViewDocument::create(&ident(), &select(2), "", 1).unwrap();
    assert!(!there.created_from(&other, None));
}

#[test]
fn a_landed_commit_is_recognised() {
    let base = ViewDocument::create(&ident(), &select(1), "s3://b/v", 1).unwrap();
    let next = base.replace(&select(2), 2).unwrap();
    assert!(next.shows(&next));
    assert!(!base.shows(&next));
    assert!(!base.replace(&select(2), 3).unwrap().shows(&next));
}

#[test]
fn metadata_files_are_numbered_and_compressed_as_javas() {
    let named = |properties: &[(&str, &str)], base: Option<&str>| {
        let mut draft = select(1);
        for (k, v) in properties {
            draft.properties.insert((*k).into(), (*v).into());
        }
        ViewDocument::create(&ident(), &draft, "s3://b/v", 1)
            .unwrap()
            .next_location(base)
    };
    let first = named(&[], None).unwrap();
    assert!(first.starts_with("s3://b/v/metadata/00000-"), "{first}");
    assert!(first.ends_with(".gz.metadata.json"), "{first}");
    let next = named(
        &[(COMPRESSION, "NONE"), (METADATA_PATH, "s3://b/m/")],
        Some("s3://b/v/metadata/00041-abc.metadata.json"),
    )
    .unwrap();
    assert!(next.starts_with("s3://b/m/00042-"), "{next}");
    assert!(!next.contains(".gz"), "{next}");
    let unnumbered = named(&[], Some("s3://b/v/metadata/x.json")).unwrap();
    assert!(unnumbered.contains("/00000-"), "{unnumbered}");
    let error = named(&[(COMPRESSION, "zstd")], None).unwrap_err();
    assert!(error.to_string().contains("zstd"), "{error}");
    assert!(named(&[], Some("m/2147483647-a.metadata.json")).is_err());
}

#[test]
fn an_encoded_document_reads_back() {
    let view = ViewDocument::create(&ident(), &select(1), "s3://b/v", 1).unwrap();
    let plain = view.encoded(false).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&plain).unwrap(),
        *view.json()
    );
    let packed = view.encoded(true).unwrap();
    assert!(packed.starts_with(&[0x1f, 0x8b]));
}

#[test]
fn a_type_iceberg_has_not_is_refused() {
    let mut draft = select(1);
    draft.columns = vec![TableColumn::new("x", DataType::Null, true)];
    let error = ViewDocument::create(&ident(), &draft, "s3://b/v", 1).unwrap_err();
    assert!(error.to_string().contains("unknown type"), "{error}");
}
