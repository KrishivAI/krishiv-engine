// SPDX-License-Identifier: Apache-2.0
//! The `xml` data source against the Spark 4.2.1 and 4.3.0 runs in `tests/fixtures/spark-{4.2.0,4.3.0}/xml-source.json`
//! (`tests/scripts/gen_xml_goldens.py`): every read case reads its document as a file and compares the columns and the rows
//! as text; every write case writes a one-row query and compares the file's text. A case that differs is listed in
//! `KNOWN_GAPS` and must keep differing (a ratchet).
#![cfg(test)]
#![expect(
    clippy::unwrap_in_result,
    reason = "a test: a malformed fixture should fail loudly"
)]

use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_cast::display::array_value_to_string;
use arrow_schema::DataType;
use futures::executor::block_on;
use krishiv_session::Session;
use serde_json::{Map, Value};

/// Cases the engine does not match yet, each with its reason.
const KNOWN_GAPS: &[&str] = &[
    // `ignoreNamespace` on a read is refused by the shared reader (`KRISHIV_UNSUPPORTED_FEATURE`).
    "namespaces_ignored",
];

fn fixture(dir: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(dir)
        .join("xml-source.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// A cell as the generator prints it: text for a leaf, objects and arrays for nested values.
fn plain(a: &ArrayRef, i: usize) -> Value {
    if a.is_null(i) {
        return Value::Null;
    }
    match a.data_type() {
        DataType::Struct(fields) => {
            let s = a.as_struct();
            let mut m = Map::new();
            for (f, c) in fields.iter().zip(s.columns()) {
                m.insert(f.name().clone(), plain(c, i));
            }
            Value::Object(m)
        }
        DataType::List(_) => {
            let l = a.as_list::<i32>().value(i);
            Value::Array((0..l.len()).map(|j| plain(&l, j)).collect())
        }
        // The array's zone needs `chrono-tz` to format; the session zone is UTC, so print the wall clock.
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(_)) => {
            let t = a
                .as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                .value_as_datetime(i)
                .unwrap();
            // As Python's `str(datetime)`: no fraction at a whole second, else six digits.
            let fmt = if t.and_utc().timestamp_subsec_micros() == 0 {
                "%Y-%m-%d %H:%M:%S"
            } else {
                "%Y-%m-%d %H:%M:%S%.6f"
            };
            Value::String(t.format(fmt).to_string())
        }
        _ => Value::String(array_value_to_string(a, i).unwrap()),
    }
}

fn class_of(e: &krishiv_common::error::KrishivError) -> String {
    e.to_string()
}

fn run_read(case: &Value) -> Result<(Vec<Value>, Vec<Value>), String> {
    let s = Session::new().map_err(|e| e.to_string())?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xml");
    std::fs::write(&path, case["input"].as_str().unwrap()).unwrap();
    let mut r = s.read().format("xml");
    for (k, v) in case["options"].as_object().unwrap() {
        r = r.option(k, v.as_str().unwrap());
    }
    if let Some(ddl) = case["schema_ddl"].as_str() {
        r = r.schema_ddl(ddl).map_err(|e| class_of(&e))?;
    }
    let df = r.load([path.to_str().unwrap()]);
    let batches = block_on(df.collect()).map_err(|e| class_of(&e))?;
    let mut columns = Vec::new();
    let mut rows = Vec::new();
    for b in &batches {
        if columns.is_empty() {
            columns = b
                .schema()
                .fields()
                .iter()
                .map(|f| Value::String(f.name().clone()))
                .collect();
        }
        for i in 0..b.num_rows() {
            rows.push(Value::Array(
                b.columns().iter().map(|c| plain(c, i)).collect(),
            ));
        }
    }
    Ok((columns, rows))
}

fn run_write(case: &Value) -> Result<String, String> {
    let s = Session::new().map_err(|e| e.to_string())?;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let df = block_on(s.sql(case["query"].as_str().unwrap())).map_err(|e| class_of(&e))?;
    let mut w = df.write().format("xml");
    for (k, v) in case["options"].as_object().unwrap() {
        w = w.option(k, v.as_str().unwrap());
    }
    block_on(w.save(out.to_str().unwrap())).map_err(|e| class_of(&e))?;
    let mut parts: Vec<_> = std::fs::read_dir(&out)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("part-"))
        })
        .collect();
    parts.sort();
    Ok(std::fs::read_to_string(&parts[0]).unwrap())
}

/// The failure of `case`, if it does not match; `None` when it does.
fn check(case: &Value) -> Option<String> {
    let want_class = case["error"]["error_class"].as_str();
    let is_error = !case["error"].is_null();
    if case["kind"] == "read" {
        match run_read(case) {
            Err(e) if is_error => want_class
                .is_some_and(|c| !e.contains(c))
                .then(|| format!("error {e}, want {want_class:?}")),
            Err(e) => Some(format!("failed: {e}")),
            Ok(_) if is_error => Some("read, want an error".to_owned()),
            Ok((columns, rows)) => {
                let want_columns: Vec<Value> = case["columns"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|c| c[0].clone())
                    .collect();
                if columns != want_columns {
                    return Some(format!("columns {columns:?}, want {want_columns:?}"));
                }
                let want = case["rows"].as_array().unwrap();
                (&rows != want).then(|| format!("rows {rows:?}, want {want:?}"))
            }
        }
    } else {
        match run_write(case) {
            Err(e) if is_error => want_class
                .is_some_and(|c| !e.contains(c))
                .then(|| format!("error {e}, want {want_class:?}")),
            Err(e) => Some(format!("failed: {e}")),
            Ok(_) if is_error => Some("written, want an error".to_owned()),
            Ok(text) => {
                let want = case["output"].as_str().unwrap();
                (text.trim_end() != want.trim_end()).then(|| format!("{text:?}, want {want:?}"))
            }
        }
    }
}

#[test]
fn xml_source_matches_spark() {
    let mut bad = Vec::new();
    let mut stale = Vec::new();
    for dir in ["spark-4.2.0", "spark-4.3.0"] {
        let fx = fixture(dir);
        for case in fx["cases"].as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let id = format!("{dir}/{name}");
            let gap = KNOWN_GAPS.iter().any(|g| *g == name || *g == id);
            match (check(case), gap) {
                (Some(why), false) => bad.push(format!("{id}: {why}")),
                (None, true) => stale.push(id),
                _ => {}
            }
        }
    }
    assert!(
        stale.is_empty(),
        "now matching, remove from KNOWN_GAPS: {stale:?}"
    );
    assert!(
        bad.is_empty(),
        "{} cases differ:\n{}",
        bad.len(),
        bad.join("\n")
    );
}
