// SPDX-License-Identifier: Apache-2.0
//! Spark's `image` data source against real Spark 4.2.1 and 4.3.0 runs: every case of
//! `tests/fixtures/spark-<v>/image-source.json` (generator: `tests/scripts/gen_image_source_goldens.py`).

#![expect(clippy::unwrap_used, reason = "test code over a committed fixture")]

use std::fs;
use std::path::Path;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_schema::DataType as A;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;
use krishiv_types::DataType;
use serde_json::{Map, Value, json};

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn cell(a: &dyn Array, i: usize, root: &str) -> Value {
    if a.is_null(i) {
        return Value::Null;
    }
    match a.data_type() {
        A::Int32 => json!(a.as_primitive::<Int32Type>().value(i)),
        A::Int64 => json!(a.as_primitive::<Int64Type>().value(i)),
        A::Utf8View => json!(a.as_string_view().value(i).replace(root, "<root>")),
        A::Utf8 => json!(a.as_string::<i32>().value(i).replace(root, "<root>")),
        A::BinaryView => json!({"hex": hex(a.as_binary_view().value(i))}),
        A::Binary => json!({"hex": hex(a.as_binary::<i32>().value(i))}),
        A::Struct(fields) => {
            let s = a.as_struct();
            let mut out = Map::new();
            for (f, c) in fields.iter().zip(s.columns()) {
                out.insert(f.name().clone(), cell(c.as_ref(), i, root));
            }
            Value::Object(out)
        }
        other => json!(format!("unexpected type {other}")),
    }
}

fn run(case: &Value, root: &str) -> Result<Value, KrishivError> {
    let s = Session::builder().build()?;
    let mut reader = s.read();
    for (k, v) in case["options"].as_object().unwrap() {
        reader = reader.option(k, v.as_str().unwrap());
    }
    let paths: Vec<String> = case["paths"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| format!("{root}/{}", p.as_str().unwrap()))
        .collect();
    let df = reader.format("image").load(paths);
    block_on(df.schema())?;
    block_on(df.create_or_replace_temp_view("t"))?;
    let df = block_on(s.sql(case["sql"].as_str().unwrap()))?;
    let mut schema = Vec::new();
    for f in block_on(df.schema())?.fields() {
        let t = DataType::from_arrow_field(f)?;
        schema.push(
            json!({"name": f.name(), "type": t.simple_string(), "nullable": f.is_nullable()}),
        );
    }
    let mut rows = Vec::new();
    for b in block_on(df.collect())? {
        for i in 0..b.num_rows() {
            let row: Vec<Value> = b
                .columns()
                .iter()
                .map(|c| cell(c.as_ref(), i, root))
                .collect();
            rows.push(Value::from(row));
        }
    }
    Ok(json!({"schema": schema, "rows": rows}))
}

#[test]
fn image_source_matches_spark() {
    let mut failures = Vec::new();
    for release in ["4.2.1", "4.3.0"] {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "../../tests/fixtures/spark-{release}/image-source.json"
        ));
        let doc: Value = serde_json::from_str(&fs::read_to_string(fixture).unwrap()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        for (name, data) in doc["files"].as_object().unwrap() {
            let text = data.as_str().unwrap();
            let bytes: Vec<u8> = (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect();
            let path = root.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
        }
        for case in doc["cases"].as_array().unwrap() {
            let got = run(case, root.to_str().unwrap());
            match (case.get("ok"), &got) {
                (Some(want), Ok(got)) if want == got => {}
                // Spark raises a bare `IllegalArgumentException` (no error class) with `For input string:
                // "yes"` for the one error case; the engine names the option and the value.
                (None, Err(e))
                    if {
                        let e = e.to_string();
                        e.contains("dropInvalid") && e.contains("yes")
                    } => {}
                (want, got) => failures.push(format!(
                    "{release} {}\n    want {want:?}\n    got  {got:?}",
                    case["name"]
                )),
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
