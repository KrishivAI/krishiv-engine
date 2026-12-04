// SPDX-License-Identifier: Apache-2.0
//! Records holding strings that fail at their last character at any depth,
//! kept or lost as Spark 4.3.0 keeps or loses them: generated records and
//! Spark's result (`tests/fixtures/spark-4.3.0/json-failed-strings.json`,
//! `tests/scripts/gen_json_failed_strings.py`).

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::tests::{options, read, rows_of};
use crate::request::ScanRequest;

const GOLDEN: &str =
    include_str!("../../../../tests/fixtures/spark-4.3.0/json-failed-strings.json");

/// The golden's schema: `a bigint`, then struct, list and map columns of
/// `pair` (`struct<x:string,y:bigint>`) one to three levels deep, then
/// `t string, _corrupt_record string`.
fn columns() -> SchemaRef {
    let utf8 = |n: &str| Field::new(n, DataType::Utf8View, true);
    let int = |n: &str| Field::new(n, DataType::Int64, true);
    let map = |value: DataType| {
        let entry = vec![
            Field::new("key", DataType::Utf8View, false),
            Field::new("value", value, true),
        ];
        let entries = Field::new("entries", DataType::Struct(entry.into()), false);
        DataType::Map(Arc::new(entries), false)
    };
    let list = |e: DataType| DataType::List(Arc::new(Field::new("element", e, true)));
    let with_y = |f: Field| DataType::Struct(vec![f, int("y")].into());
    let pair = DataType::Struct(vec![utf8("x"), int("y")].into());
    let strings = map(DataType::Utf8View);
    Arc::new(Schema::new(vec![
        int("a"),
        Field::new("s", pair.clone(), true),
        Field::new("m", strings.clone(), true),
        Field::new("ms", map(pair.clone()), true),
        Field::new(
            "s3",
            with_y(Field::new("l", list(pair.clone()), true)),
            true,
        ),
        Field::new("s4", with_y(Field::new("q", pair.clone(), true)), true),
        Field::new(
            "s5",
            with_y(Field::new("l", list(strings.clone()), true)),
            true,
        ),
        Field::new(
            "s6",
            with_y(Field::new("l", list(list(pair.clone())), true)),
            true,
        ),
        Field::new("mm", map(strings.clone()), true),
        Field::new(
            "l2",
            list(with_y(Field::new("q", pair.clone(), true))),
            true,
        ),
        Field::new("s7", with_y(Field::new("m", strings.clone(), true)), true),
        Field::new("ll", list(list(pair)), true),
        Field::new("lm", list(strings), true),
        utf8("t"),
        utf8("_corrupt_record"),
    ]))
}

#[test]
fn records_with_failed_strings_are_kept_or_lost_as_spark_does() {
    let golden: serde_json::Value = serde_json::from_str(GOLDEN).expect("golden");
    let rows = golden["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 3200);
    let columns = columns();
    let mut differ = Vec::new();
    for row in rows {
        let record = row["record"].as_str().expect("record");
        let kept = row["kept"].as_bool().expect("kept");
        for multi in [false, true] {
            let o = options(&serde_json::json!({"multiLine": multi.to_string()}));
            let got = read(
                record.as_bytes(),
                &o,
                &ScanRequest::all(Arc::clone(&columns)),
            )
            .expect("read");
            // Only `a` and the corrupt record: a kept record may hold
            // nested values the text renderer does not show.
            let width = columns.fields().len();
            let got = rows_of(&[got[0].project(&[0, width - 1]).expect("project")]);
            // Every record holds a failed string: it is malformed either way.
            assert_eq!(got[0][1].as_deref(), Some(record), "{record:?}");
            if (got[0][0].as_deref() == Some("1")) != kept {
                differ.push(format!("{multi} kept={kept} {record:?}"));
            }
        }
    }
    assert!(
        differ.is_empty(),
        "{} differ:\n{}",
        differ.len(),
        differ.join("\n")
    );
}
