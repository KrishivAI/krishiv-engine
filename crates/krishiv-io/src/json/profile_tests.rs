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
            // The lone `\ud83d` keeps its own character (U+F003D): Spark's
            // Java name keeps the surrogate, never a plain `?`.
            let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(names, ["a", "b", "n\u{f003d}x"]);
            let got =
                rows_of(&read(json, &opts(multi, exact), &ScanRequest::all(schema)).expect("read"));
            assert_eq!(
                got,
                [vec![
                    Some("1".to_owned()),
                    Some("k".to_owned()),
                    Some("2".to_owned())
                ]]
            );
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

/// A member name holding a lone surrogate never matches a field named `?`
/// (the `?` it reads as): Spark 3.5.10 reads the field as NULL; Spark 4.2.1
/// leaves the record malformed (`qfield.py` in perf4-jfu-probe).
#[test]
fn a_lone_surrogate_name_does_not_match_a_question_mark_field() {
    let text = concat!(
        "{\"s\":{\"\\ud800\":1},\"t\":1}\n",
        "{\"s\":{\"?\":2},\"t\":2}\n",
        "{\"s\":[{\"\\udc00\":3}],\"t\":3}\n",
        "{\"\\ud800\":4,\"t\":4}\n",
    );
    let q = || DataType::Struct(vec![Field::new("?", DataType::Int32, true)].into());
    let schema = |first: Field| {
        Arc::new(Schema::new(vec![
            first,
            Field::new("t", DataType::Int32, true),
            Field::new("_corrupt_record", DataType::Utf8, true),
        ]))
    };
    let r1 = r#"{"s":{"\ud800":1},"t":1}"#;
    let r2 = r#"{"s":{"?":2},"t":2}"#;
    let r3 = r#"{"s":[{"\udc00":3}],"t":3}"#;
    let r4 = r#"{"\ud800":4,"t":4}"#;
    let row = |a: &str, t: &str, c: &str| vec![a.to_owned(), t.to_owned(), c.to_owned()];
    let bad = |raw: &str| row("null", "null", raw);
    // Spark 4.2.1: every record with a lone surrogate in a name is malformed.
    let v4 = |second: Vec<String>| vec![bad(r1), second, bad(r3), bad(r4)];
    let cases = [
        (
            Field::new("s", q(), true),
            vec![
                row("{null}", "1", "null"),
                row("{2}", "2", "null"),
                row("null", "3", r3),
                row("null", "4", "null"),
            ],
            v4(row("{2}", "2", "null")),
        ),
        (
            Field::new(
                "s",
                DataType::List(Arc::new(Field::new("element", q(), true))),
                true,
            ),
            vec![
                row("null", "1", r1),
                row("null", "2", r2),
                row("[{null}]", "3", "null"),
                row("null", "4", "null"),
            ],
            v4(row("null", "2", r2)),
        ),
        (
            Field::new("?", DataType::Int32, true),
            ["1", "2", "3", "4"]
                .map(|t| row("null", t, "null"))
                .to_vec(),
            v4(row("null", "2", "null")),
        ),
    ];
    for (first, v35, v42) in cases {
        let req = ScanRequest::all(schema(first.clone()));
        for (o, want) in [
            (opts(false, false), v35),
            (options(&serde_json::json!({})), v42),
        ] {
            let got: Vec<Vec<String>> = read(text.as_bytes(), &o, &req)
                .expect("read")
                .iter()
                .flat_map(|b| {
                    (0..b.num_rows())
                        .map(|i| b.columns().iter().map(|c| cell(c.as_ref(), i)).collect())
                })
                .collect();
            assert_eq!(got, want, "{}", first.name());
        }
    }
}

/// One value of a struct, list, integer or string column, as Spark shows it.
fn cell(a: &dyn arrow_array::Array, i: usize) -> String {
    if a.is_null(i) {
        return "null".to_owned();
    }
    match a.data_type() {
        DataType::Struct(_) => {
            let s = a.as_struct();
            let v: Vec<String> = s.columns().iter().map(|c| cell(c.as_ref(), i)).collect();
            format!("{{{}}}", v.join(","))
        }
        DataType::List(_) => {
            let l = a.as_list::<i32>().value(i);
            let v: Vec<String> = (0..l.len()).map(|j| cell(l.as_ref(), j)).collect();
            format!("[{}]", v.join(","))
        }
        DataType::Int32 => a
            .as_primitive::<arrow_array::types::Int32Type>()
            .value(i)
            .to_string(),
        DataType::Int64 => a
            .as_primitive::<arrow_array::types::Int64Type>()
            .value(i)
            .to_string(),
        _ => a.as_string::<i32>().value(i).to_owned(),
    }
}

/// Under the 3.5 profile a member name holding a lone surrogate infers a
/// field of its own, apart from a `?` member, sorted by its UTF-16 unit, and
/// an inferred read fills it; a map key shows it as `?` (Spark 3.5.10 run:
/// `qinfer.py` in perf4-jfu-probe).
#[test]
fn a_lone_surrogate_name_infers_its_own_field() {
    let text = concat!(
        "{\"\\ud800\":4,\"t\":4}\n",
        "{\"?\":1,\"t\":1}\n",
        "{\"s\":{\"\\udc00\":5,\"?\":6,\"\\ue000\":7},\"t\":5}\n",
    );
    let o = opts(false, false);
    let schema = infer(text.as_bytes(), &o).expect("infer");
    let lone = |unit: u32| {
        char::from_u32(0xF_0000 + unit - 0xD800)
            .expect("char")
            .to_string()
    };
    let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names, ["?", "s", "t", &lone(0xD800)]);
    let DataType::Struct(nested) = schema.field(1).data_type() else {
        panic!("s is a struct: {schema:?}");
    };
    let nested: Vec<String> = nested.iter().map(|f| f.name().clone()).collect();
    assert_eq!(nested, ["?", &lone(0xDC00), "\u{e000}"]);
    let got = read(text.as_bytes(), &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    let got: Vec<Vec<String>> = got
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|i| b.columns().iter().map(|c| cell(c.as_ref(), i)).collect())
        })
        .collect();
    let row = |v: [&str; 4]| v.map(str::to_owned).to_vec();
    assert_eq!(
        got,
        [
            row(["null", "null", "4", "4"]),
            row(["1", "null", "1", "null"]),
            row(["null", "{6,5,7}", "5", "null"]),
        ]
    );
    // A map key shows the surrogate as `?`.
    let map = Arc::new(Schema::new(vec![Field::new_map(
        "m",
        "entries",
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, true),
        false,
        true,
    )]));
    let got = read(b"{\"m\":{\"a\\ud800\":8}}\n", &o, &ScanRequest::all(map)).expect("read");
    let keys = got[0]
        .column(0)
        .as_map()
        .keys()
        .as_string::<i32>()
        .value(0)
        .to_owned();
    assert_eq!(keys, "a?");
}

/// From the 4.2 profile no member name is keyed unless the read names an
/// `encoding` (`krishiv.io.json.surrogates` is on before 4.2), so a genuine
/// U+F0000 (the stand-in of a lone U+D800 on a keyed read) is a plain
/// character: a map
/// key keeps it, the compact text of a string column writes its UTF-16 pair,
/// and inference sorts it by that pair (`String.compareTo`: U+10000, units
/// D800 DC00, before U+F0000, units DB80 DC00, before U+E000).
#[test]
fn a_private_use_name_is_a_plain_character_from_4_2() {
    let o = options(&serde_json::json!({}));
    let map = Arc::new(Schema::new(vec![Field::new_map(
        "m",
        "entries",
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, true),
        false,
        true,
    )]));
    for text in [
        "{\"m\":{\"\\udb80\\udc00\":8}}\n",
        "{\"m\":{\"\u{f0000}\":8}}\n",
    ] {
        let got = read(text.as_bytes(), &o, &ScanRequest::all(Arc::clone(&map))).expect("read");
        let key = got[0]
            .column(0)
            .as_map()
            .keys()
            .as_string::<i32>()
            .value(0)
            .to_owned();
        assert_eq!(key, "\u{f0000}", "{text}");
    }
    // Exact string parsing off (a 4.x session with the 3.5 text switch):
    // the compact text, never a lone surrogate.
    let compact = options(&serde_json::json!({EXACT_STRINGS_CONF: "false"}));
    let got = read(
        "{\"s\":{\"\u{f0000}\":1}}\n".as_bytes(),
        &compact,
        &ScanRequest::all(ddl("s string")),
    )
    .expect("read");
    assert_eq!(
        rows_of(&got),
        [vec![Some("{\"\\uDB80\\uDC00\":1}".to_owned())]]
    );
    let schema = infer(
        "{\"\u{f0000}\":1,\"\u{10000}\":2,\"\u{e000}\":3}\n".as_bytes(),
        &o,
    )
    .expect("infer");
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["\u{10000}", "\u{f0000}", "\u{e000}"]);
}

/// From the 4.2 profile a read that names an `encoding` still keeps an
/// escaped lone surrogate in a member name, as Spark 4.x does: the name is
/// keyed by its stand-in, so a map key shows `?`, the compact text writes the
/// escape and inference sorts it by its UTF-16 unit (after `?`, before
/// U+E000).
#[test]
fn an_encoding_keys_a_lone_surrogate_name_from_4_2() {
    let o = options(&serde_json::json!({"encoding": "UTF-8"}));
    let map = Arc::new(Schema::new(vec![Field::new_map(
        "m",
        "entries",
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, true),
        false,
        true,
    )]));
    let got = read(b"{\"m\":{\"a\\ud800\":8}}\n", &o, &ScanRequest::all(map)).expect("read");
    let key = got[0]
        .column(0)
        .as_map()
        .keys()
        .as_string::<i32>()
        .value(0)
        .to_owned();
    assert_eq!(key, "a?");
    let compact = options(&serde_json::json!({"encoding": "UTF-8", EXACT_STRINGS_CONF: "false"}));
    let got = read(
        b"{\"s\":{\"\\ud800\":1}}\n",
        &compact,
        &ScanRequest::all(ddl("s string")),
    )
    .expect("read");
    assert_eq!(rows_of(&got), [vec![Some("{\"\\uD800\":1}".to_owned())]]);
    let schema = infer(b"{\"\\ue000\":3,\"\\ud800\":1,\"?\":2}\n", &o).expect("infer");
    let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names, ["?", "\u{f0000}", "\u{e000}"]);
}
