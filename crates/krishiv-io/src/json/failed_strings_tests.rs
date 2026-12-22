// SPDX-License-Identifier: Apache-2.0
//! Records holding strings that fail at their last character at any depth,
//! kept or lost as Spark 4.3.0 keeps or loses them: generated records and
//! Spark's result (`tests/fixtures/spark-4.3.0/json-failed-strings.json`,
//! `tests/scripts/gen_json_failed_strings.py`).

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};

use krishiv_common::error::ErrorClass;

use super::tests::{classes_of, options, read, rows_of};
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
    assert_eq!(rows.len(), 4000);
    let columns = columns();
    let mut differ = Vec::new();
    for row in rows {
        let record = row["record"].as_str().expect("record");
        let kept = row["kept"].as_bool().expect("kept");
        // `t` is read unless the root converter never reached it.
        let t = (kept && row.get("t_lost").is_none()).then_some("k");
        for multi in [false, true] {
            let o = options(&serde_json::json!({"multiLine": multi.to_string()}));
            let got = read(
                record.as_bytes(),
                &o,
                &ScanRequest::all(Arc::clone(&columns)),
            )
            .expect("read");
            // Only `a`, `t` and the corrupt record: a kept record may hold
            // nested values the text renderer does not show.
            let width = columns.fields().len();
            let t_at = width - 2;
            let got = rows_of(&[got[0].project(&[0, t_at, width - 1]).expect("project")]);
            // Every record holds a failed string: it is malformed either way.
            assert_eq!(got[0][2].as_deref(), Some(record), "{record:?}");
            if got[0][0].as_deref() != kept.then_some("1") || got[0][1].as_deref() != t {
                differ.push(format!("{multi} kept={kept} t={t:?} {record:?}"));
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

/// A scalar the list's element type does not take, before a failed string
/// in the same list: the scalar throws out of the list, the struct above
/// skips the rest of it, and the failed string's stray quote then leaves the
/// struct and the root, so the record is lost; under a map it is kept.
/// Spark 4.3.0, local[1] (review of #1155 at e511bd381, rerun 12-04).
#[test]
fn a_scalar_that_does_not_convert_in_a_list_skips_the_list_as_spark_does() {
    let utf8 = |n: &str| Field::new(n, DataType::Utf8View, true);
    let list = |e: DataType| DataType::List(Arc::new(Field::new("element", e, true)));
    let entry = vec![
        Field::new("key", DataType::Utf8View, false),
        Field::new("value", list(DataType::Int64), true),
    ];
    let entries = Field::new("entries", DataType::Struct(entry.into()), false);
    let sl = vec![Field::new("l", list(DataType::Int64), true), utf8("x")];
    let sd = vec![Field::new("l", list(DataType::Date32), true)];
    let columns: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("sl", DataType::Struct(sl.into()), true),
        Field::new("li", list(DataType::Int64), true),
        Field::new("ml", DataType::Map(Arc::new(entries), false), true),
        Field::new("sd", DataType::Struct(sd.into()), true),
        utf8("t"),
        utf8("_corrupt_record"),
    ]));
    let width = columns.fields().len();
    for (member, kept) in [
        (r#""sl":{"l":["w",Q],"x":"ok"}"#, false),
        (r#""sl":{"l":["w",3,Q],"x":"ok"}"#, false),
        (r#""sl":{"l":[true,Q]}"#, false),
        (r#""li":["w",Q]"#, false),
        (r#""sl":{"l":[3,Q],"x":"ok"}"#, true),
        (r#""sl":{"l":[Q,"w"],"x":"ok"}"#, true),
        (r#""sl":{"l":[99999999999999999999,Q]}"#, false),
        (r#""sl":{"l":[1.5,Q]}"#, false),
        (r#""sl":{"l":[{"z":1},Q]}"#, false),
        (r#""ml":{"k":["w",Q]}"#, true),
        (r#""ml":{"k":[3,Q]}"#, true),
        (r#""sd":{"l":["nope",Q]}"#, false),
        (r#""sd":{"l":["2020-01-01",Q]}"#, true),
        (r#""sl":{"l":["",Q]}"#, false),
        (r#""sl":{"l":[null,Q]}"#, true),
    ] {
        let record = format!(r#"{{"a":1,{},"t":"k"}}"#, member.replace('Q', "\"\u{1}\""));
        for multi in [false, true] {
            let o = options(&serde_json::json!({"multiLine": multi.to_string()}));
            let got = read(
                record.as_bytes(),
                &o,
                &ScanRequest::all(Arc::clone(&columns)),
            )
            .expect("read");
            let got = rows_of(&[got[0].project(&[0, width - 1]).expect("project")]);
            assert_eq!(got[0][1].as_deref(), Some(record.as_str()), "{record:?}");
            assert_eq!(
                got[0][0].as_deref(),
                kept.then_some("1"),
                "{multi} {record:?}"
            );
        }
    }
}

/// A `FAILFAST` read of a record holding a string that cannot be decoded and
/// a member that does not convert keeps that member's cause, as Spark 4.3.0
/// (`badRecordException.orElse`): the replay leaves the member to its column.
#[test]
fn a_member_that_does_not_convert_keeps_its_cause_under_failfast() {
    use ErrorClass::{
        CannotParseJsonField, FailedReadFileNoHint, MalformedRecordInParsingWithoutSuggestion,
    };
    let columns: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("t", DataType::Utf8View, true),
        Field::new("_corrupt_record", DataType::Utf8View, true),
    ]));
    // `ED A0 80` is not UTF-8; Jackson skips it without decoding.
    let records: [&[u8]; 2] = [
        b"{\"a\":\"w\",\"u\":\"\xED\xA0\x80\"}",
        b"{\"a\":\"w\",\"u\":\"\xED\xA0\x80\",\"t\":\"k\"}",
    ];
    for multi_line in [false, true] {
        let o =
            options(&serde_json::json!({"mode": "FAILFAST", "multiLine": multi_line.to_string()}));
        for record in records {
            let e =
                read(record, &o, &ScanRequest::all(Arc::clone(&columns))).expect_err("failfast");
            assert_eq!(
                classes_of(&e),
                [
                    FailedReadFileNoHint,
                    MalformedRecordInParsingWithoutSuggestion,
                    CannotParseJsonField
                ],
                "{} multiLine {multi_line}",
                String::from_utf8_lossy(record)
            );
        }
    }
}

/// The cause `FAILFAST` names for a value that does not convert, as Spark
/// 4.2.0 and 4.3.0 word it (runs of 2026-12-13): the field (`NULL` in an
/// array), the opening bracket of an object or array, the type's SQL name.
#[test]
fn the_cause_of_a_value_that_does_not_convert_reads_as_sparks() {
    let cause = |record: &str, ddl: &str, o: serde_json::Value| {
        let t = krishiv_types::parse_data_type(&format!("struct<{ddl}>")).expect("ddl");
        let DataType::Struct(fields) = t.to_arrow() else {
            panic!("struct");
        };
        let schema = Arc::new(Schema::new(fields));
        let e =
            read(record.as_bytes(), &options(&o), &ScanRequest::all(schema)).expect_err("failfast");
        e.causes().last().expect("a cause").to_string()
    };
    let field = |name: &str, value: &str, token: &str, target: &str| {
        format!(
            "Cannot parse the field name {name} and the value {value} of the JSON token type {token} \
             to target Spark data type \"{target}\"."
        )
    };
    let cast = |value: &str, target: &str| {
        format!(
            "The value {value} of the type \"STRING\" cannot be cast to \"{target}\" because it is \
             malformed."
        )
    };
    let empty =
        |target: &str| format!("Failed to parse an empty string for data type \"{target}\".");
    let deep = "array<struct<`a b`: string, c: array<map<string,int>>>>";
    let deep_sql = "ARRAY<STRUCT<`a b`: STRING, c: ARRAY<MAP<STRING, INT>>>>";
    for (record, ddl, want) in [
        (
            r#"{"v":7}"#,
            format!("v {deep}"),
            field("'v'", "7", "VALUE_NUMBER_INT", deep_sql),
        ),
        (
            r#"{"it's":[1]}"#,
            "`it's` int".into(),
            field(r"'it\'s'", "[", "START_ARRAY", "INT"),
        ),
        (
            r#"{"v":{"a":1}}"#,
            "v date".into(),
            field("'v'", "{", "START_OBJECT", "DATE"),
        ),
        (
            r#"{"v":[[1]]}"#,
            "v array<int>".into(),
            field("NULL", "[", "START_ARRAY", "INT"),
        ),
        (
            r#"{"v":{"k":7}}"#,
            "v struct<k: struct<z: int>>".into(),
            field("'k'", "7", "VALUE_NUMBER_INT", "STRUCT<z: INT>"),
        ),
        (
            r#"{"v":""}"#,
            "v map<string,int>".into(),
            empty("MAP<STRING, INT>"),
        ),
        (r#"{"v":[""]}"#, "v array<int>".into(), empty("INT")),
        (r#"{"v":"z'z"}"#, "v date".into(), cast(r"'z\'z'", "DATE")),
        (
            r#"{"v":"2020-13-45"}"#,
            "v timestamp".into(),
            cast("'2020-13-45'", "TIMESTAMP"),
        ),
        (
            r#"{"v":[{"k":"abc"}]}"#,
            "v array<struct<k: double>>".into(),
            "Cannot parse the value 'abc' of the field `k` as target spark data type DoubleType"
                .into(),
        ),
        (
            r#"{"v":"abc"}"#,
            "v float".into(),
            "Cannot parse the value 'abc' of the field `v` as target spark data type FloatType"
                .into(),
        ),
    ] {
        let got = cause(record, &ddl, serde_json::json!({"mode": "FAILFAST"}));
        assert!(got.contains(&want), "{record} {ddl}: {got}\nwant {want}");
    }
    // A pattern's failure is Java's own: the record's error has no cause with a class.
    for (ddl, option) in [("v date", "dateFormat"), ("v timestamp", "timestampFormat")] {
        let got = cause(
            r#"{"v":"zz"}"#,
            ddl,
            serde_json::json!({"mode": "FAILFAST", option: "dd/MM/yyyy"}),
        );
        assert!(got.contains("Malformed records are detected"), "{got}");
    }
}

/// A record with many failed values builds one error, the one `FAILFAST`
/// shows, and none in the other modes: a float's error holds the whole
/// record's text.
#[test]
fn a_record_builds_the_error_of_its_first_failure_only() {
    let real = |n: &str| Field::new(n, DataType::Float64, true);
    let element = DataType::Struct(vec![real("f"), real("g")].into());
    let list = DataType::List(Arc::new(Field::new("element", element, true)));
    let schema = Arc::new(Schema::new(vec![real("f"), Field::new("a", list, true)]));
    let req = ScanRequest::all(schema);
    let many = |one: &str| vec![one; 2_000].join(",");
    let records = [
        format!("{{\"a\":[{}]}}\n", many(r#"{"f":"x"}"#)),
        format!("{{\"a\":[{}]}}\n", many(r#"{"f":[1],"g":{}}"#)),
        format!("{{{}}}\n", many(r#""f":"x""#)),
        format!("{{{}}}\n", many(r#""a":1"#)),
        format!("[{}]\n", many(r#"{"f":"x"}"#)),
    ];
    let built = || super::convert::BUILT.with(std::cell::Cell::get);
    for record in &records {
        for (mode, errors) in [("FAILFAST", 1), ("PERMISSIVE", 0), ("DROPMALFORMED", 0)] {
            let before = built();
            let got = read(
                record.as_bytes(),
                &options(&serde_json::json!({"mode": mode})),
                &req,
            );
            assert_eq!(got.is_err(), mode == "FAILFAST", "{mode}");
            assert_eq!(built() - before, errors, "{mode}: {}", &record[..30]);
        }
    }
}

/// An array's element that fails outright fails the array with its own error,
/// not that of a partial element before it (Spark 4.2.0 run of 2026-12-13).
#[test]
fn an_element_that_fails_outright_gives_the_array_its_error() {
    let pair = DataType::Struct(vec![Field::new("y", DataType::Int64, true)].into());
    let list = DataType::List(Arc::new(Field::new("element", pair, true)));
    let req = ScanRequest::all(Arc::new(Schema::new(vec![Field::new("a", list, true)])));
    let o = options(&serde_json::json!({"mode": "FAILFAST"}));
    let e = read(b"{\"a\":[{\"y\":[1]},7]}\n", &o, &req).expect_err("a bad record");
    let cause = e.causes().last().expect("a cause");
    assert_eq!(cause.error_class(), ErrorClass::CannotParseJsonField);
    assert!(cause.to_string().contains("STRUCT<y: BIGINT>"), "{cause}");
}
