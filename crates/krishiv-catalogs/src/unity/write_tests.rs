// SPDX-License-Identifier: Apache-2.0
//! The UC-8 write calls of `UnityClient` against a fake server: wire forms, the answers a caller acts on, and the
//! rule that a 5xx is never sent twice.

use krishiv_common::secret::SecretString;

use super::{RestAuth, RestCaller, UcNewTable, UcWriteError, UnityClient, UnityConfig};
use crate::http_test_server::{Reply, Seen, Server, serve};
use crate::unity::client::UcColumn;

fn path(seen: &Seen) -> &str {
    seen.target.split('?').next().unwrap_or("")
}

fn client_of(server: &Server) -> UnityClient {
    let mut c = UnityConfig::new(&server.base, "unity").unwrap();
    c.allow_http = true;
    c.auth = RestAuth::Token(SecretString::new("tok-w"));
    UnityClient::new("uc", c).unwrap()
}

fn new_table() -> UcNewTable {
    UcNewTable {
        schema: "default".into(),
        name: "t1".into(),
        format: "DELTA",
        columns: vec![
            UcColumn {
                name: "id".into(),
                type_text: "bigint".into(),
                nullable: false,
                position: None,
                partition_index: None,
                comment: None,
                data_type: None,
            },
            UcColumn {
                name: "amt".into(),
                type_text: "decimal(10,2)".into(),
                nullable: true,
                position: None,
                partition_index: None,
                comment: Some("money".into()),
                data_type: None,
            },
        ],
        location: "s3://bucket/wh/t1".into(),
        comment: None,
    }
}

#[test]
fn create_schema_posts_name_and_catalog_with_the_bearer() {
    let server = serve(|_| Reply::Json(200, r#"{"name":"s1"}"#.into()));
    let client = client_of(&server);
    client
        .create_schema_as(&RestCaller::server(), "s1", Some("c"))
        .unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "POST");
    assert_eq!(path(&seen[0]), "/api/2.1/unity-catalog/schemas");
    assert_eq!(seen[0].header("authorization"), Some("Bearer tok-w"));
    let body: serde_json::Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(
        body,
        serde_json::json!({"name": "s1", "catalog_name": "unity", "comment": "c"})
    );
}

#[test]
fn deletes_send_no_body_accept_an_empty_answer_and_force_is_a_query() {
    let server = serve(|_| Reply::Json(200, String::new()));
    let client = client_of(&server);
    let caller = RestCaller::server();
    client.delete_schema_as(&caller, "s1", true).unwrap();
    client.delete_schema_as(&caller, "s1", false).unwrap();
    client.delete_table_as(&caller, "s1", "t1").unwrap();
    let seen = server.seen();
    assert!(
        seen.iter()
            .all(|s| s.method == "DELETE" && s.body.is_empty())
    );
    assert_eq!(
        seen[0].target,
        "/api/2.1/unity-catalog/schemas/unity.s1?force=true"
    );
    assert_eq!(seen[1].target, "/api/2.1/unity-catalog/schemas/unity.s1");
    assert_eq!(seen[2].target, "/api/2.1/unity-catalog/tables/unity.s1.t1");
}

#[test]
fn create_table_posts_an_external_table_with_ordered_columns() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    let client = client_of(&server);
    client
        .create_table_as(&RestCaller::server(), &new_table())
        .unwrap();
    let seen = server.seen();
    assert_eq!(path(&seen[0]), "/api/2.1/unity-catalog/tables");
    let b: serde_json::Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(b["table_type"], "EXTERNAL");
    assert_eq!(b["data_source_format"], "DELTA");
    assert_eq!(b["storage_location"], "s3://bucket/wh/t1");
    assert_eq!(b["catalog_name"], "unity");
    assert_eq!(b["schema_name"], "default");
    let cols = b["columns"].as_array().unwrap();
    assert_eq!(cols[0]["type_name"], "LONG");
    // Key order is not significant to a JSON reader.
    let field: serde_json::Value =
        serde_json::from_str(cols[0]["type_json"].as_str().unwrap()).unwrap();
    assert_eq!(
        field,
        serde_json::json!({"name":"id","type":"long","nullable":false,"metadata":{}})
    );
    assert_eq!(cols[0]["position"], 0);
    assert_eq!(cols[1]["type_name"], "DECIMAL");
    assert_eq!(cols[1]["type_text"], "decimal(10,2)");
    assert_eq!(cols[1]["position"], 1);
    assert_eq!(cols[1]["comment"], "money");
}

#[test]
fn already_exists_and_not_found_are_told_apart_and_other_answers_fail() {
    let server = serve(|r| match path(r) {
        "/api/2.1/unity-catalog/schemas" => Reply::Json(
            409,
            r#"{"error_code":"SCHEMA_ALREADY_EXISTS","message":"secret words"}"#.into(),
        ),
        "/api/2.1/unity-catalog/tables" => {
            Reply::Json(404, r#"{"error_code":"SCHEMA_NOT_FOUND"}"#.into())
        }
        _ => Reply::Json(
            403,
            r#"{"error_code":"PERMISSION_DENIED","message":"secret words"}"#.into(),
        ),
    });
    let client = client_of(&server);
    let caller = RestCaller::server();
    assert!(matches!(
        client.create_schema_as(&caller, "s1", None),
        Err(UcWriteError::AlreadyExists)
    ));
    assert!(matches!(
        client.create_table_as(&caller, &new_table()),
        Err(UcWriteError::NotFound)
    ));
    match client.delete_table_as(&caller, "s1", "t1") {
        Err(UcWriteError::Failed(e)) => assert!(!e.to_string().contains("secret words")),
        other => panic!("expected a failure, got {other:?}"),
    }
}

#[test]
fn a_server_error_is_sent_once_and_bad_names_send_nothing() {
    let server = serve(|_| Reply::Json(500, "{}".into()));
    let client = client_of(&server);
    let caller = RestCaller::server();
    assert!(matches!(
        client.create_schema_as(&caller, "s1", None),
        Err(UcWriteError::Unclear(_))
    ));
    assert_eq!(server.seen().len(), 1, "a 5xx must never be resent");
    for bad in ["", "..", "a/b"] {
        assert!(matches!(
            client.delete_schema_as(&caller, bad, false),
            Err(UcWriteError::Failed(_))
        ));
        assert!(matches!(
            client.delete_table_as(&caller, "s1", bad),
            Err(UcWriteError::Failed(_))
        ));
    }
    assert_eq!(server.seen().len(), 1);
}

fn col(name: &str, type_text: &str) -> UcColumn {
    UcColumn {
        name: name.into(),
        type_text: type_text.into(),
        nullable: true,
        position: None,
        partition_index: None,
        comment: None,
        data_type: None,
    }
}

#[test]
fn column_types_use_uc_names_and_spark_json() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    let client = client_of(&server);
    let mut t = new_table();
    t.columns = vec![
        col("a", "tinyint"),
        col("b", "smallint"),
        col("c", "int"),
        col("d", "struct<x:int,y:array<string>>"),
        col("e", "array<bigint>"),
        col("f", "map<string,double>"),
        col("g", "timestamp_ntz"),
    ];
    client.create_table_as(&RestCaller::server(), &t).unwrap();
    let b: serde_json::Value = serde_json::from_str(&server.seen()[0].body).unwrap();
    let cols = b["columns"].as_array().unwrap();
    let names: Vec<&str> = cols
        .iter()
        .map(|c| c["type_name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "BYTE",
            "SHORT",
            "INT",
            "STRUCT",
            "ARRAY",
            "MAP",
            "TIMESTAMP_NTZ"
        ]
    );
    let json = |i: usize| -> serde_json::Value {
        serde_json::from_str(cols[i]["type_json"].as_str().unwrap()).unwrap()
    };
    assert_eq!(json(0)["type"], "byte");
    assert_eq!(json(2)["type"], "integer");
    assert_eq!(json(3)["type"]["type"], "struct");
    assert_eq!(json(3)["type"]["fields"][1]["type"]["type"], "array");
    assert_eq!(json(4)["type"]["elementType"], "long");
    assert_eq!(json(5)["type"]["type"], "map");
}

/// A decimal carries its precision and scale as fields of their own, and a type given with the column keeps
/// the nullability of nested fields that `type_text` cannot say.
#[test]
fn a_decimal_has_precision_and_scale_and_a_given_type_keeps_nested_nullability() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    let client = client_of(&server);
    let mut t = new_table();
    let strict = krishiv_types::DataType::Struct(krishiv_types::StructType::new([
        krishiv_types::StructField::new("x", krishiv_types::DataType::Integer, false),
    ]));
    let mut s = col("s", "struct<x:int>");
    s.data_type = Some(strict);
    t.columns = vec![col("d", "decimal(10,2)"), col("i", "int"), s];
    client.create_table_as(&RestCaller::server(), &t).unwrap();
    let body = serde_json::from_str::<serde_json::Value>(&server.seen()[0].body).unwrap();
    let cols = body["columns"].as_array().unwrap();
    assert_eq!(cols[0]["type_precision"], 10);
    assert_eq!(cols[0]["type_scale"], 2);
    assert!(cols[1].get("type_precision").is_none());
    let json: serde_json::Value =
        serde_json::from_str(cols[2]["type_json"].as_str().unwrap()).unwrap();
    assert_eq!(json["type"]["fields"][0]["nullable"], false, "{json}");
}

#[test]
fn a_column_type_uc_cannot_take_sends_nothing() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    let client = client_of(&server);
    let mut t = new_table();
    t.columns = vec![col("a", "not a type")];
    assert!(matches!(
        client.create_table_as(&RestCaller::server(), &t),
        Err(UcWriteError::Failed(_))
    ));
    t.columns = vec![col("a", "variant")];
    assert!(matches!(
        client.create_table_as(&RestCaller::server(), &t),
        Err(UcWriteError::Failed(_))
    ));
    assert!(server.seen().is_empty());
}
