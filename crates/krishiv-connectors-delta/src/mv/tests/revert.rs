// SPDX-License-Identifier: Apache-2.0
//! `mv/revert.rs` `revert_metadata`: Q's schema nullable everywhere, the head's comments by
//! path, column-mapping ids and physical names kept where the type at the path is unchanged
//! and new past `maxColumnId` otherwise, §2.4's properties, the rest of the head kept.

use serde_json::{Value, json};

use crate::mv::revert::revert_metadata;

fn field(name: &str, ty: Value, meta: Value) -> Value {
    let mut f = serde_json::Map::new();
    f.insert("name".to_owned(), name.into());
    f.insert("type".to_owned(), ty);
    f.insert("nullable".to_owned(), false.into());
    f.insert("metadata".to_owned(), meta);
    Value::Object(f)
}

fn mapped(id: i64, physical: &str) -> Value {
    json!({ "delta.columnMapping.id": id, "delta.columnMapping.physicalName": physical })
}

fn head(schema: &Value, config: &Value) -> Value {
    json!({
        "id": "t-1",
        "name": null,
        "description": "the MV",
        "format": { "provider": "parquet", "options": {} },
        "schemaString": schema.to_string(),
        "partitionColumns": ["k"],
        "createdTime": 1234,
        "configuration": config,
    })
}

fn run(head: &Value, q: &Value, retention: Option<&str>) -> (Value, Value) {
    let mut n = 0;
    let mut next = || {
        n += 1;
        format!("col-new-{n}")
    };
    let out = revert_metadata(head, q, retention, &mut next).unwrap();
    let schema = serde_json::from_str(out["schemaString"].as_str().unwrap()).unwrap();
    (out, schema)
}

#[test]
fn an_unmapped_revert_keeps_the_head_and_writes_q_nullable_with_comments() {
    let h = head(
        &json!({ "type": "struct", "fields": [
            field("K", json!("integer"), json!({ "comment": "the key" })),
            field("old", json!("string"), json!({})),
            field("v", json!("long"), json!({ "comment": "a long" })),
        ]}),
        &json!({ "user.x": "1", "delta.appendOnly": "true" }),
    );
    let q = json!({ "type": "struct", "fields": [
        field("k", json!("integer"), json!({})),
        field("arr", json!({ "type": "array", "elementType": "long", "containsNull": false }), json!({})),
        field("m", json!({ "type": "map", "keyType": "string", "valueType": "long", "valueContainsNull": false }), json!({})),
        field("v", json!("string"), json!({})),
    ]});
    let (out, schema) = run(&h, &q, Some("interval 14 days"));
    assert_eq!(
        schema,
        json!({ "type": "struct", "fields": [
            { "name": "k", "type": "integer", "nullable": true, "metadata": { "comment": "the key" } },
            { "name": "arr", "type": { "type": "array", "elementType": "long", "containsNull": true }, "nullable": true, "metadata": {} },
            { "name": "m", "type": { "type": "map", "keyType": "string", "valueType": "long", "valueContainsNull": true }, "nullable": true, "metadata": {} },
            // A changed type drops the comment (§2.5).
            { "name": "v", "type": "string", "nullable": true, "metadata": {} },
        ]})
    );
    for k in [
        "id",
        "name",
        "description",
        "format",
        "partitionColumns",
        "createdTime",
    ] {
        assert_eq!(out[k], h[k], "{k}");
    }
    assert_eq!(
        out["configuration"],
        json!({
            "user.x": "1",
            "delta.appendOnly": "false",
            "delta.enableDeletionVectors": "true",
            "delta.enableChangeDataFeed": "false",
            "delta.setTransactionRetentionDuration": "interval 14 days",
        })
    );
}

#[test]
fn a_mapped_revert_keeps_ids_by_path_and_type_and_numbers_new_ones_past_the_max() {
    let h = head(
        &json!({ "type": "struct", "fields": [
            field("a", json!("long"), mapped(1, "col-a")),
            field("b", json!("string"), mapped(2, "col-b")),
            field("s", json!({ "type": "struct", "fields": [
                field("x", json!("long"), mapped(4, "col-x")),
                field("y", json!("long"), mapped(5, "col-y")),
            ]}), mapped(3, "col-s")),
        ]}),
        &json!({ "delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "7" }),
    );
    let q = json!({ "type": "struct", "fields": [
        field("A", json!("long"), json!({})),
        field("b", json!("integer"), json!({})),
        field("s", json!({ "type": "struct", "fields": [
            field("x", json!("long"), json!({})),
            field("z", json!("long"), json!({})),
        ]}), json!({})),
        field("c", json!("date"), json!({})),
    ]});
    let (out, schema) = run(&h, &q, None);
    let meta = |path: &[usize]| {
        let mut f = &schema["fields"][path[0]];
        for i in &path[1..] {
            f = &f["type"]["fields"][*i];
        }
        f["metadata"].clone()
    };
    // Same type at the path (names case-insensitive): kept.
    assert_eq!(meta(&[0]), mapped(1, "col-a"));
    // Type changed: new id after the max, a new physical name.
    assert_eq!(meta(&[1]), mapped(8, "col-new-1"));
    // A changed struct gets a new id; its unchanged child keeps its own, a new child is new.
    assert_eq!(meta(&[2]), mapped(9, "col-new-2"));
    assert_eq!(meta(&[2, 0]), mapped(4, "col-x"));
    assert_eq!(meta(&[2, 1]), mapped(10, "col-new-3"));
    assert_eq!(meta(&[3]), mapped(11, "col-new-4"));
    assert_eq!(schema["fields"][0]["name"], "A");
    assert_eq!(
        out["configuration"]["delta.columnMapping.maxColumnId"],
        "11"
    );
    assert_eq!(out["configuration"]["delta.columnMapping.mode"], "name");
    assert!(
        out["configuration"]
            .get("delta.setTransactionRetentionDuration")
            .is_none()
    );
}

#[test]
fn a_mapped_revert_never_lowers_the_max_and_a_kind_change_drops_the_children() {
    let h = head(
        &json!({ "type": "struct", "fields": [
            field("s", json!({ "type": "struct", "fields": [
                field("x", json!("long"), mapped(2, "col-x")),
            ]}), mapped(1, "col-s")),
        ]}),
        &json!({ "delta.columnMapping.mode": "id", "delta.columnMapping.maxColumnId": "40" }),
    );
    // `s` is now an array of structs: nothing under it is the head's.
    let q = json!({ "type": "struct", "fields": [
        field("s", json!({ "type": "array", "containsNull": false, "elementType": { "type": "struct", "fields": [
            field("x", json!("long"), json!({})),
        ]}}), json!({})),
    ]});
    let (out, schema) = run(&h, &q, None);
    assert_eq!(schema["fields"][0]["metadata"], mapped(41, "col-new-1"));
    assert_eq!(
        schema["fields"][0]["type"]["elementType"]["fields"][0]["metadata"],
        mapped(42, "col-new-2")
    );
    assert_eq!(
        out["configuration"]["delta.columnMapping.maxColumnId"],
        "42"
    );
}

#[test]
fn a_max_column_id_at_i64_max_refuses_a_new_column() {
    let h = head(
        &json!({"type": "struct", "fields": []}),
        &json!({
            "delta.columnMapping.mode": "name",
            "delta.columnMapping.maxColumnId": i64::MAX.to_string(),
        }),
    );
    let q = json!({"type": "struct", "fields": [field("x", json!("long"), json!({}))]});
    let mut next = || "col-new".to_owned();
    let err = revert_metadata(&h, &q, None, &mut next).unwrap_err();
    assert!(err.contains("maxColumnId"), "{err}");
}

#[test]
fn a_partition_column_q_spells_in_another_case_is_listed_under_q_name() {
    let mut h = head(
        &json!({ "type": "struct", "fields": [field("K", json!("integer"), json!({}))] }),
        &json!({}),
    );
    h["partitionColumns"] = json!(["K"]);
    let q = json!({ "type": "struct", "fields": [field("k", json!("integer"), json!({}))] });
    let (out, schema) = run(&h, &q, None);
    assert_eq!(schema["fields"][0]["name"], "k");
    assert_eq!(out["partitionColumns"], json!(["k"]));
}

#[test]
fn a_nested_field_changing_only_in_case_keeps_the_parents_mapping_and_q_spelling() {
    let struct_of = |child: &str, meta: Value| {
        field(
            "s",
            json!({ "type": "struct", "fields": [field(child, json!("long"), mapped(2, "col-x"))]}),
            meta,
        )
    };
    let h = head(
        &json!({ "type": "struct", "fields": [struct_of("x", mapped(1, "col-s"))]}),
        &json!({ "delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "2" }),
    );
    let q = json!({ "type": "struct", "fields": [struct_of("X", json!({}))]});
    let (_, schema) = run(&h, &q, None);
    assert_eq!(schema["fields"][0]["metadata"], mapped(1, "col-s"));
    assert_eq!(schema["fields"][0]["type"]["fields"][0]["name"], "X");
    assert_eq!(
        schema["fields"][0]["type"]["fields"][0]["metadata"],
        mapped(2, "col-x")
    );
    // A real nested rename still gets a new parent id.
    let renamed = json!({ "type": "struct", "fields": [struct_of("y", json!({}))]});
    let (_, schema) = run(&h, &renamed, None);
    assert_eq!(schema["fields"][0]["metadata"], mapped(3, "col-new-1"));
}
