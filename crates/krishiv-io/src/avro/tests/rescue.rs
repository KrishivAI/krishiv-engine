// SPDX-License-Identifier: Apache-2.0
//! `with_rescued_data` over an Avro container file; the rules are those of
//! Parquet (`src/parquet/rescue_tests.rs`).

use std::sync::Arc;

use apache_avro::types::Value;
use arrow_schema::{DataType, Field, Schema};

use super::{Env, apache_write, env_options_none};
use crate::csv::tests::rows_of;
use crate::request::ScanRequest;
use crate::rescued::RescuedData;

const SCHEMA: &str = r#"{"type":"record","name":"r","fields":[
    {"name":"a","type":"int"},
    {"name":"b","type":"string"},
    {"name":"n","type":["null",{"type":"record","name":"s","fields":[
        {"name":"x","type":"long"},{"name":"l","type":{"type":"array","items":"int"}}]}]}
]}"#;

fn record(a: i32, b: &str, n: Option<i64>) -> Value {
    let n = match n {
        None => Value::Union(0, Box::new(Value::Null)),
        Some(x) => Value::Union(
            1,
            Box::new(Value::Record(vec![
                ("x".to_owned(), Value::Long(x)),
                (
                    "l".to_owned(),
                    Value::Array(vec![Value::Int(1), Value::Int(2)]),
                ),
            ])),
        ),
    };
    Value::Record(vec![
        ("a".to_owned(), Value::Int(a)),
        ("b".to_owned(), Value::String(b.to_owned())),
        ("n".to_owned(), n),
    ])
}

#[test]
fn unknown_columns_and_mismatches_are_rescued() {
    let env = Env::new();
    let file = env.put(
        "f.avro",
        apache_write(SCHEMA, &[record(1, "x", Some(9)), record(2, "y", None)]),
    );
    let field = |n: &str, t| Field::new(n, t, true);
    let schema = Arc::new(Schema::new(vec![
        field("a", DataType::Int32),
        field("b", DataType::Int32),
        field("r", DataType::Utf8View),
    ]));
    let o = env_options_none().with_rescued_data(Some(RescuedData::new("r").with_file_path(false)));
    let some = |s: &str| Some(s.to_owned());
    assert_eq!(
        rows_of(&env.scan(&file, &ScanRequest::all(schema), &o).unwrap()),
        [
            [some("1"), None, some(r#"{"b":"x","n":{"x":9,"l":[1,2]}}"#)],
            [some("2"), None, some(r#"{"b":"y"}"#)],
        ]
    );
}
