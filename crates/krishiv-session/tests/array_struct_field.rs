// SPDX-License-Identifier: Apache-2.0
//! `items.price` over an array of structs (SC-02), replayed from real Spark 3.5.9, 4.0.0, 4.1.0 and 4.2.0 runs
//! (`tests/scripts/gen_array_struct_field_goldens.py`).
#![cfg(test)]
use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, SchemaRef};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::{DataFrame, Session};
use krishiv_types::DataType;
use serde_json::Value;

const VERSIONS: [(&str, SparkProfile); 4] = [
    ("3.5.9", SparkProfile::V3_5),
    ("4.0.0", SparkProfile::V4_0),
    ("4.1.0", SparkProfile::V4_1),
    ("4.2.0", SparkProfile::V4_2),
];

/// Value `i` of `a` as Python prints it (the goldens hold `str()` of `PySpark`'s values).
fn python(a: &dyn Array, i: usize) -> String {
    if a.is_null(i) {
        return "None".to_owned();
    }
    let list = |v: &dyn Array| {
        let items: Vec<_> = (0..v.len()).map(|k| python(v, k)).collect();
        format!("[{}]", items.join(", "))
    };
    match a.data_type() {
        ArrowType::List(_) => list(&a.as_list::<i32>().value(i)),
        ArrowType::LargeList(_) => list(&a.as_list::<i64>().value(i)),
        ArrowType::Struct(fields) => {
            let s = a.as_struct();
            let items: Vec<_> = fields
                .iter()
                .zip(s.columns())
                .map(|(f, c)| format!("{}={}", f.name(), python(c, i)))
                .collect();
            format!("Row({})", items.join(", "))
        }
        ArrowType::Map(..) => {
            let entries = a.as_map().value(i);
            let items: Vec<_> = (0..entries.len())
                .map(|k| {
                    format!(
                        "{}: {}",
                        python(entries.column(0), k),
                        python(entries.column(1), k)
                    )
                })
                .collect();
            format!("{{{}}}", items.join(", "))
        }
        ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View => {
            format!(
                "'{}'",
                arrow_cast::display::array_value_to_string(a, i).unwrap()
            )
        }
        ArrowType::Boolean => if a.as_boolean().value(i) {
            "True"
        } else {
            "False"
        }
        .to_owned(),
        _ => arrow_cast::display::array_value_to_string(a, i).unwrap(),
    }
}

/// Every row, a top-level string without quotes and a NULL as `None`.
fn rows(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let cell = |c: &dyn Array, i: usize| {
        (!c.is_null(i)).then(|| {
            let text = python(c, i);
            match text.strip_prefix('\'').and_then(|t| t.strip_suffix('\'')) {
                Some(plain) => plain.to_owned(),
                None => text,
            }
        })
    };
    batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(move |i| b.columns().iter().map(|c| cell(c, i)).collect())
        })
        .collect()
}

type Answer = (SchemaRef, Vec<RecordBatch>);

async fn answer(df: Result<DataFrame, KrishivError>) -> Result<Answer, KrishivError> {
    let df = df?;
    Ok((df.schema().await?, df.collect().await?))
}

fn run(s: &Session, case: &Value) -> Result<Answer, KrishivError> {
    block_on(async {
        match case["sql"].as_str() {
            Some(sql) => answer(s.sql(sql).await).await,
            None => {
                let column = case["select"].as_str().unwrap();
                answer(Ok(s.table("t").order_by(["id"]).select([column]))).await
            }
        }
    })
}

/// `text` without the numbers of its expression ids (`items#12` as `items#`).
fn without_ids(text: &str) -> String {
    let mut parts = text.split('#');
    let mut out = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        out.push('#');
        out.push_str(part.trim_start_matches(|c: char| c.is_ascii_digit()));
    }
    out
}

/// Why `got` is not what Spark did in `case`.
fn mismatch(case: &Value, got: &Result<Answer, KrishivError>) -> Option<String> {
    let Some(schema) = case["schema"].as_array() else {
        let Err(e) = got else {
            return Some(format!("succeeds, Spark fails: {case}"));
        };
        // Spark 3.5's `treeNode` is its plan's text, which Krishiv prints its own way.
        let params: BTreeMap<String, String> = case["parameters"]
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(k, _)| *k != "treeNode")
            .map(|(k, v)| (k.clone(), without_ids(v.as_str().unwrap_or_default())))
            .collect();
        let actual: BTreeMap<String, String> = e
            .message_parameters()
            .iter()
            .filter(|(k, _)| *k != "treeNode")
            .map(|(k, v)| (k.to_string(), without_ids(v)))
            .collect();
        let same = e.error_class().name() == case["error_class"] && actual == params;
        return (!same).then(|| format!("{} {actual:?}, Spark {case}", e.error_class().name()));
    };
    let (actual, batches) = match got {
        Ok(answer) => answer,
        Err(e) => return Some(format!("fails: {e}")),
    };
    // A lambda variable's id and Spark's internal name of a lateral alias are not compared.
    let unstable = |name: &str| name.contains('#') || name.contains("lateralAliasReference");
    let columns: Vec<_> = schema
        .iter()
        .zip(actual.fields())
        .map(|(f, a)| {
            let name = f["name"].as_str().unwrap();
            let name = if unstable(name) {
                a.name().as_str()
            } else {
                name
            };
            (name.to_owned(), f["type"].clone(), f["nullable"] == true)
        })
        .collect();
    let fields: Vec<_> = actual
        .fields()
        .iter()
        .map(|f| {
            let ty = DataType::from_arrow(f.data_type()).unwrap().json();
            let ty: Value = serde_json::from_str(&ty).unwrap();
            (f.name().clone(), ty, f.is_nullable())
        })
        .collect();
    if fields != columns || schema.len() != fields.len() {
        return Some(format!("{fields:?}, Spark {columns:?}"));
    }
    let mut expected: Vec<Vec<Option<String>>> =
        serde_json::from_value(case["rows"].clone()).unwrap();
    let mut actual = rows(batches);
    // Without an ORDER BY the order is not part of the answer.
    if !case["sql"]
        .as_str()
        .unwrap_or_default()
        .contains("ORDER BY")
    {
        expected.sort();
        actual.sort();
    }
    (actual != expected).then(|| format!("{actual:?}, Spark {expected:?}"))
}

#[test]
fn a_field_of_an_array_of_structs_answers_as_spark() {
    let mut wrong = Vec::new();
    for (version, profile) in VERSIONS {
        let dir = tempfile::tempdir().unwrap();
        let s = Session::builder()
            .profile(profile)
            .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
            .build()
            .unwrap();
        let path = format!(
            "{}/../../tests/fixtures/spark-{version}/array-struct-field.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let golden: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        for sql in golden["setup"].as_array().unwrap() {
            block_on(async { s.sql(sql.as_str().unwrap()).await?.collect().await }).unwrap();
        }
        for case in golden["cases"].as_array().unwrap() {
            let sensitive = case["case_sensitive"] == true;
            let set = |on: bool| {
                let sql = format!("SET spark.sql.caseSensitive = {on}");
                block_on(async { s.sql(&sql).await?.collect().await }).unwrap();
            };
            if sensitive {
                set(true);
            }
            let got = run(&s, case);
            if sensitive {
                set(false);
            }
            if let Some(why) = mismatch(case, &got) {
                let what = case["sql"].as_str().or(case["select"].as_str());
                wrong.push(format!("{version} {}\n    {why}", what.unwrap()));
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

/// The replay above compares class names read from the JSON; this keeps the refusals of SC-02 in the goldens.
#[test]
fn the_goldens_hold_each_refusal() {
    let classes: std::collections::BTreeSet<String> = VERSIONS
        .iter()
        .flat_map(|(version, _)| {
            let path = format!(
                "{}/../../tests/fixtures/spark-{version}/array-struct-field.json",
                env!("CARGO_MANIFEST_DIR")
            );
            let golden: Value =
                serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
            let cases = golden["cases"].as_array().unwrap().clone();
            cases
                .into_iter()
                .filter_map(|c| c["error_class"].as_str().map(str::to_owned))
        })
        .collect();
    for class in [
        "AMBIGUOUS_REFERENCE_TO_FIELDS",
        // Spark 3.5 only.
        "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.CORRELATED_COLUMN_IS_NOT_ALLOWED_IN_PREDICATE",
        "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_CORRELATED_REFERENCE_DATA_TYPE",
    ] {
        assert!(classes.contains(class), "no golden case for {class}");
    }
}
