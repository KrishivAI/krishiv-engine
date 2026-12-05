// SPDX-License-Identifier: Apache-2.0
//! JSON reads under the switches of older profiles, as Spark 3.5.7, 4.0.0
//! and 4.1.0 read (`2026-12-02-s4-r-3-json-text-probe7.scala` in
//! krishiv-internal's `research/qa/probes`).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_schema::{DataType, Field, Schema};

use super::options::{EXACT_STRINGS_CONF, SURROGATES_CONF};
use super::tests::{ddl, infer, options, read, rows_of};
use crate::request::ScanRequest;

const COLUMNS: &str = "a bigint, b string, _corrupt_record string";

/// The options of Spark 3.5 (`exact` off) and of 4.0 and 4.1 (`exact` on).
fn opts(multi: bool, exact: bool) -> crate::options::FormatOptions {
    options(&serde_json::json!({
        "multiLine": multi.to_string(),
        EXACT_STRINGS_CONF: exact.to_string(),
        SURROGATES_CONF: "true",
    }))
}

/// The values of the first row, in lines and with `multiLine`.
fn row(json: &[u8], columns: &str, exact: bool) -> Vec<Option<String>> {
    let [lines, whole] = [false, true].map(|multi| {
        let o = opts(multi, exact);
        rows_of(&read(json, &o, &ScanRequest::all(ddl(columns))).expect("read"))
    });
    assert_eq!(lines, whole);
    whole.into_iter().next().expect("a row")
}

/// Column `b` of a record that is not corrupt.
fn b_of(json: &[u8], exact: bool) -> Option<String> {
    let got = row(json, COLUMNS, exact);
    assert_eq!(got[0].as_deref(), Some("1"), "{got:?}");
    assert_eq!(got[2], None, "{got:?}");
    got[1].clone()
}

#[test]
fn encoded_surrogates_are_read() {
    for exact in [false, true] {
        for (json, want) in [
            (&b"{\"a\":1,\"b\":\"x\xed\xa0\x80y\"}"[..], "x?y"),
            (b"{\"a\":1,\"b\":\"x\xed\xb0\x80y\"}", "x?y"),
            (
                b"{\"a\":1,\"b\":\"x\xed\xa0\xbd\xed\xb8\x80y\"}",
                "x\u{1f600}y",
            ),
            (b"{\"a\":1,\"b\":\"x\xed\xa0\xbd\\ude00y\"}", "x\u{1f600}y"),
            (b"{\"a\":1,\"b\":'x\xed\xa0\x80y'}", "x?y"),
            (b"{\"a\":1,\"n\xed\xa0\x80\":2,\"b\":\"k\"}", "k"),
            (b"{\"a\":1,\"zz\":\"p\xed\xa0\x80q\",\"b\":\"k\"}", "k"),
        ] {
            assert_eq!(b_of(json, exact).as_deref(), Some(want), "{exact}");
        }
        let json = b"{\"a\":1,\"b\":\"x\xed\xa0\x80y\"}";
        for multi in [false, true] {
            let schema = infer(json, &opts(multi, exact)).expect("infer");
            assert_eq!(schema, ddl("a bigint, b string"));
        }
        // A malformed byte after it is still an error.
        let got = row(b"{\"a\":1,\"b\":\"x\xed\xa0\x80y\xff\"}", COLUMNS, exact);
        assert_eq!(
            got,
            [
                None,
                None,
                Some("{\"a\":1,\"b\":\"x\u{fffd}y\u{fffd}\"}".to_owned())
            ]
        );
    }
}

#[test]
fn a_field_name_with_a_lone_surrogate_is_read() {
    let json = br#"{"a":1,"n\ud83dx":2,"b":"k"}"#;
    for exact in [false, true] {
        assert_eq!(b_of(json, exact).as_deref(), Some("k"));
        for multi in [false, true] {
            let schema = infer(json, &opts(multi, exact)).expect("infer");
            assert_eq!(schema, ddl("a bigint, b string, n?x bigint"));
        }
    }
    let nested = br#"{"a":1,"b":{ "n\ud83dx":2}}"#;
    assert_eq!(b_of(nested, true).as_deref(), Some(r#"{ "n\ud83dx":2}"#));
}

#[test]
fn a_string_column_takes_jacksons_text_under_3_5() {
    for (value, compact) in [
        (
            r#"{ "x" : 1.0, "y":[ 1e2 ,"A"] }"#,
            r#"{"x":1.0,"y":[100.0,"A"]}"#,
        ),
        ("1.10", "1.1"),
        ("1e400", "\"Infinity\""),
        ("-0", "0"),
        ("NaN", "\"NaN\""),
        ("true", "true"),
    ] {
        let json = format!("{{\"a\":1,\"b\":{value}}}");
        assert_eq!(b_of(json.as_bytes(), false).as_deref(), Some(compact));
        assert_eq!(b_of(json.as_bytes(), true).as_deref(), Some(value));
    }
    // In a struct's string field too.
    let fields = vec![
        Field::new("x", DataType::Utf8View, true),
        Field::new("y", DataType::Int64, true),
    ];
    let schema = Arc::new(Schema::new(vec![Field::new(
        "s",
        DataType::Struct(fields.into()),
        true,
    )]));
    let json = br#"{"s":{"x":{ "k" : 1e2 },"y":2}}"#;
    let got = read(json, &opts(true, false), &ScanRequest::all(schema)).expect("read");
    let x = got[0].column(0).as_struct().column(0);
    assert_eq!(x.as_string_view().value(0), r#"{"k":100.0}"#);
    // And in a UTF-16 file that was detected, which 4.0 reads as malformed.
    let text: Vec<u8> =
        r#"{"a":1,"b":{ "x" : 1e2 }}"#.encode_utf16().flat_map(u16::to_le_bytes).collect();
    for (exact, want) in [(false, Some(r#"{"x":100.0}"#)), (true, None)] {
        let req = ScanRequest::all(ddl("a bigint, b string"));
        let got = rows_of(&read(&text, &opts(true, exact), &req).expect("read"));
        assert_eq!(got[0][1].as_deref(), want, "{exact}");
    }
}

#[test]
fn a_broken_string_inside_a_compact_string_column_is_as_spark_3_5_reads_it() {
    // Spark 3.5.7 (and 4.2.0 with exact strings off): a bad escape at any
    // depth makes the record malformed; a lone escaped surrogate inside is
    // written back as its escape, read directly it is `?`.
    let corrupt = |json: &str| {
        let got = row(json.as_bytes(), COLUMNS, false);
        assert_eq!(got[..2], [None, None], "{json}: {got:?}");
        assert_eq!(got[2].as_deref(), Some(json), "{json}");
    };
    for json in [
        r#"{"a":1,"b":{"x":"\q","y":1}}"#,
        r#"{"a":1,"b":["x","\q",2]}"#,
        r#"{"a":1,"b":"\q"}"#,
        r#"{"a":1,"b":{"x":{"c":["\q"]}}}"#,
        r#"{"a":1,"b":[{"x":"x\qy"}]}"#,
    ] {
        corrupt(json);
    }
    for (json, want) in [
        (
            r#"{"a":1,"b":{"x":"\ud800","y":1}}"#,
            r#"{"x":"\uD800","y":1}"#,
        ),
        (r#"{"a":1,"b":["\ud800",2]}"#, r#"["\uD800",2]"#),
        (r#"{"a":1,"b":"\ud800"}"#, "?"),
        (r#"{"a":1,"b":{"x":"ok"}}"#, r#"{"x":"ok"}"#),
        // A lone surrogate in a member name is written as its escape too
        // (Spark 3.5.10 run: `nestkey.py` in perf4-jfu-probe).
        (r#"{"a":1,"b":{"\ud800":1}}"#, r#"{"\uD800":1}"#),
        (r#"{"a":1,"b":{"a\ud800b":"x"}}"#, r#"{"a\uD800b":"x"}"#),
        (
            r#"{"a":1,"b":[{"\udc00":"\ud800"}]}"#,
            r#"[{"\uDC00":"\uD800"}]"#,
        ),
        (
            r#"{"a":1,"b":{"ok":1,"\ud800":{"c\udc00":2},"x\ud801":3}}"#,
            r#"{"ok":1,"\uD800":{"c\uDC00":2},"x\uD801":3}"#,
        ),
    ] {
        assert_eq!(
            b_of(json.as_bytes(), false).as_deref(),
            Some(want),
            "{json}"
        );
    }
}
