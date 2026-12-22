// SPDX-License-Identifier: Apache-2.0
//! The boolean read options of the text, Parquet and Avro file sources
//! against the Spark 4.2.1 and 4.3.0 runs of
//! `tests/scripts/probe_file_bool_options.py`
//! (`tests/fixtures/spark-<v>/file-bool-options.json`). None is trimmed:
//! text `wholetext` and Parquet `mergeSchema` are Scala's `toBoolean` (a
//! classless `IllegalArgumentException`, here
//! `KRISHIV_INVALID_FORMAT_OPTION_VALUE`), Avro's flags the
//! `DataSourceOptions` cast (`STDS_INVALID_OPTION_VALUE.WITH_MESSAGE`), and
//! Parquet's `binaryAsString`, `int96AsTimestamp` and `nanosAsLong` are
//! session confs only: Spark ignores them as read options.
#![cfg(test)]

use std::path::Path;

use arrow_schema::DataType;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

/// Spark's `simpleString` of the column types these files hold.
fn simple(schema: &arrow_schema::Schema) -> String {
    let fields: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| {
            let t = match f.data_type() {
                DataType::Int32 => "int",
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "binary",
                other => panic!("unexpected type {other}"),
            };
            format!("{}:{t}", f.name())
        })
        .collect();
    format!("struct<{}>", fields.join(","))
}

/// The schema and, for text, the rows' values; or the error.
fn read(
    s: &Session,
    dir: &Path,
    format: &str,
    option: &str,
    value: Option<&str>,
) -> Result<(String, usize, Vec<String>), KrishivError> {
    let mut r = s.read().format(format);
    if let Some(v) = value {
        r = r.option(option, v);
    }
    let df = r.load([dir.join(format).to_str().unwrap()]);
    block_on(async {
        let schema = df.schema().await?;
        let batches = df.collect().await?;
        let rows = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        let mut texts = Vec::new();
        if format == "text" {
            for b in &batches {
                let c = arrow_cast::cast(b.column(0), &DataType::Utf8).unwrap();
                let c = arrow_array::cast::AsArray::as_string::<i32>(&c);
                texts.extend(c.iter().map(|v| v.unwrap().to_owned()));
            }
        }
        Ok((simple(&schema), rows, texts))
    })
}

#[test]
fn boolean_file_options_are_read_as_spark_reads_them() {
    let dir = tempfile::tempdir().unwrap();
    let text = dir.path().join("text");
    std::fs::create_dir(&text).unwrap();
    std::fs::write(text.join("a.txt"), "x\ny\n").unwrap();
    let writer = Session::builder().build().unwrap();
    let df = block_on(writer.sql("SELECT 1 AS a, CAST('s' AS BINARY) AS b")).unwrap();
    for format in ["parquet", "avro"] {
        let out = dir.path().join(format);
        block_on(df.write().format(format).save(out.to_str().unwrap())).unwrap();
    }
    let mut checked = 0;
    let mut wrong = Vec::new();
    for (profile, version) in [(SparkProfile::V4_2, "4.2.1"), (SparkProfile::V4_3, "4.3.0")] {
        let path = format!(
            "{}/../../tests/fixtures/spark-{version}/file-bool-options.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let probe: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(probe["version"], version);
        let s = Session::builder().profile(profile).build().unwrap();
        for format in ["text", "parquet", "avro"] {
            for (case, want) in probe[format].as_object().unwrap() {
                let (option, value) = case.split_once('=').unwrap();
                let value = (value != "None").then_some(value);
                let at = format!("{version} {format} {option}={value:?}");
                let got = read(&s, dir.path(), format, option, value);
                let ok = match (want.get("schema"), &got) {
                    (Some(schema), Ok((ours, rows, texts))) => {
                        let spark_rows = want["rows"].as_array().unwrap();
                        schema == ours
                            && spark_rows.len() == *rows
                            && (format != "text"
                                || spark_rows
                                    .iter()
                                    .map(|r| r[0].as_str().unwrap())
                                    .eq(texts.iter().map(String::as_str)))
                    }
                    // Krishiv lists files without filtering by extension, so
                    // `ignoreExtension=false` is refused (a documented gap).
                    (Some(_), Err(e)) => {
                        option == "ignoreExtension"
                            && value.is_some_and(|v| v.to_lowercase().starts_with("fal"))
                            && e.error_class() == ErrorClass::KrishivUnsupportedFeature
                    }
                    (None, Ok(_)) => false,
                    (None, Err(e)) => match want["error"].as_str() {
                        None => e.error_class() == ErrorClass::KrishivInvalidFormatOptionValue,
                        Some(class) => {
                            let message = want["message"].as_str().unwrap();
                            e.error_class().name() == class
                                && message.contains(&format!("'{}'", value.unwrap()))
                                && e.to_string().contains(&format!("'{}'", value.unwrap()))
                        }
                    },
                };
                if !ok {
                    let got = got.map_err(|e| e.to_string());
                    wrong.push(format!("{at}: Spark {want}, Krishiv {got:?}"));
                }
                checked += 1;
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} cases differ:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    assert_eq!(checked, 2 * 10 * 7);
}
