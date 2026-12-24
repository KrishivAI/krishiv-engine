// SPDX-License-Identifier: Apache-2.0
//! Every table that lance-spark 0.9.0 wrote on Spark 4.2.0, read by path through the session
//! (feature `lance`) and compared with what Spark read from it
//! (`tests/fixtures/lance-spark-0.9.0/TYPES.json`).
#![cfg(test)]

use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;
use krishiv_types::DataType;
use serde_json::Value;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/lance-spark-0.9.0")
        .canonicalize()
        .unwrap()
}

/// The recorded steps that have rows: statement, schema and rows.
fn recorded() -> Vec<Value> {
    let text = std::fs::read_to_string(fixtures().join("TYPES.json")).unwrap();
    let cases: Value = serde_json::from_str(&text).unwrap();
    let steps = cases.as_object().unwrap().values();
    steps
        .flat_map(|case| case.as_array().unwrap().clone())
        .filter(|step| step["rows"].is_array())
        .collect()
}

/// The rows of `query`, whose columns are all strings.
fn strings(s: &Session, query: &str) -> Vec<Vec<Option<String>>> {
    let read = block_on(async { s.sql(query).await?.collect().await });
    let batches = read.unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut rows = Vec::new();
    for batch in batches {
        let text =
            |c: &arrow_array::ArrayRef| arrow_cast::cast(c, &arrow_schema::DataType::Utf8).unwrap();
        let columns: Vec<_> = batch.columns().iter().map(text).collect();
        for row in 0..batch.num_rows() {
            let value = |c: &arrow_array::ArrayRef| {
                let c = c.as_string::<i32>();
                arrow_array::Array::is_valid(c, row).then(|| c.value(row).to_owned())
            };
            rows.push(columns.iter().map(value).collect());
        }
    }
    rows
}

/// A recorded value as Spark casts it to a string; binary as base64.
fn spark_text(value: &Value, data_type: &Value) -> String {
    let list = |values: &[Value]| {
        let texts: Vec<_> = values
            .iter()
            .map(|v| spark_text(v, &data_type["elementType"]))
            .collect();
        format!("[{}]", texts.join(", "))
    };
    match value {
        Value::Null => "null".to_owned(),
        Value::String(text) => text.clone(),
        Value::Array(values) => list(values),
        Value::Object(fields) if data_type["type"] == "struct" => {
            let columns = data_type["fields"].as_array().unwrap();
            let texts: Vec<_> = columns
                .iter()
                .map(|c| spark_text(&fields[c["name"].as_str().unwrap()], &c["type"]))
                .collect();
            format!("{{{}}}", texts.join(", "))
        }
        Value::Object(tagged) => {
            let (tag, inner) = tagged.iter().next().unwrap();
            match (tag.as_str(), inner) {
                ("map", Value::Array(entries)) => {
                    let texts: Vec<_> = entries
                        .iter()
                        .map(|e| {
                            let key = spark_text(&e[0], &data_type["keyType"]);
                            format!("{key} -> {}", spark_text(&e[1], &data_type["valueType"]))
                        })
                        .collect();
                    format!("{{{}}}", texts.join(", "))
                }
                ("float", Value::String(text)) if text == "nan" => "NaN".to_owned(),
                ("timedelta", Value::String(text)) => {
                    assert_eq!(text, "1 day, 2:03:04.500000");
                    "INTERVAL '1 02:03:04.5' DAY TO SECOND".to_owned()
                }
                (_, Value::String(text)) => text.clone(),
                other => panic!("no text for {other:?}"),
            }
        }
        plain => plain.to_string(),
    }
}

#[test]
fn every_type_lance_spark_writes_is_read_as_spark_reads_it() {
    let s = Session::new().unwrap();
    block_on(s.sql("SET TIME ZONE 'UTC'")).unwrap();
    // As the recorded steps of `time_on` set it.
    block_on(s.sql("SET spark.sql.timeType.enabled=true")).unwrap();
    let mut tables = 0;
    for step in recorded() {
        let statement = step["step"].as_str().unwrap();
        let Some(rest) = statement.strip_prefix("SELECT * FROM lance.db.") else {
            continue;
        };
        let table = rest.split(' ').next().unwrap();
        if table.starts_with("blob_") {
            continue;
        }
        let data_type = &step["schema"][1]["type"];
        let text = if data_type == "binary" {
            "base64(v)"
        } else {
            "CAST(v AS STRING)"
        };
        let path = fixtures().join("tables").join(table);
        let query = format!(
            "SELECT CAST(id AS STRING), typeof(v), {text} FROM lance.`{}` ORDER BY id",
            path.display()
        );
        let name = DataType::from_json(&data_type.to_string()).unwrap();
        let expected: Vec<_> = step["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let v = &row["v"];
                vec![
                    Some(row["id"].to_string()),
                    Some(name.simple_string()),
                    (!v.is_null()).then(|| spark_text(v, data_type)),
                ]
            })
            .collect();
        assert_eq!(strings(&s, &query), expected, "{table}: {statement}");
        tables += 1;
    }
    assert_eq!(tables, 28);
}

/// Spark reads a descriptor of each blob; we read its bytes, as the design note says.
#[test]
fn blobs_lance_spark_writes_are_read_as_their_bytes() {
    let s = Session::new().unwrap();
    for table in ["blob_2_1", "blob_2_2"] {
        let path = fixtures().join("tables").join(table);
        let query = format!("SELECT hex(b) FROM lance.`{}` ORDER BY id", path.display());
        let expected = [Some("010203"), None, Some("")];
        let expected = expected.map(|v| vec![v.map(str::to_owned)]);
        assert_eq!(strings(&s, &query), expected, "{table}");
    }
}

#[test]
fn column_names_lance_spark_writes_are_found() {
    let s = Session::new().unwrap();
    for (table, column) in [("name0", "a b"), ("name2", "é"), ("name3", "a")] {
        let path = fixtures().join("tables").join(table);
        let query = format!(
            "SELECT CAST(`{column}` AS STRING) FROM lance.`{}`",
            path.display()
        );
        assert_eq!(strings(&s, &query), [[Some("2".to_owned())]], "{table}");
    }
}
