// SPDX-License-Identifier: Apache-2.0
//! `mode`, `encoding`, multi-line record ends (acceptance S4-R-5) and Unicode digits in numbers
//! of CSV reads. Expected values are from Spark 3.5.9, 4.0.5, 4.1.4, 4.2.0 and 4.3.0 runs (line
//! ends: 3.5.9 and 4.3.0; Unicode digits: 4.2.0).

use krishiv_common::error::ErrorClass;
use serde_json::json;

use super::options::{CsvOptions, Mode};
use super::tests::{ddl, infer, options, options_under, read, rows_of};
use crate::request::ScanRequest;
use crate::text::Charset;

#[test]
fn mode_names_are_any_case_and_any_other_text_is_permissive() {
    for (name, want) in [
        ("failfast", Mode::FailFast),
        ("DropMalformed", Mode::DropMalformed),
        ("permissive", Mode::Permissive),
        ("NONSENSE", Mode::Permissive),
        ("", Mode::Permissive),
        (" FAILFAST", Mode::Permissive),
        ("FAIL_FAST", Mode::Permissive),
    ] {
        let parsed = CsvOptions::new(&options(&json!({"mode": name})), false).expect("mode");
        assert_eq!(parsed.mode, want, "{name:?}");
    }
}

#[test]
fn encodings_are_spark_4_names_unless_java_charsets_are_on() {
    for option in ["encoding", "charset"] {
        for (name, want) in [
            ("iso-8859-1", Charset::Latin1),
            ("ISO-8859-1", Charset::Latin1),
            ("us-ascii", Charset::Ascii),
            ("UTF-8", Charset::Utf8),
            ("utf-8", Charset::Utf8),
        ] {
            let parsed = CsvOptions::new(&options(&json!({option: name})), false).expect(name);
            assert_eq!(parsed.charset, want, "{option} {name:?}");
        }
        for name in ["latin1", "utf8", "ascii", "ISO8859-1", " utf-8", "NOPE", ""] {
            for writing in [false, true] {
                let e = CsvOptions::new(&options(&json!({option: name})), writing)
                    .err()
                    .unwrap_or_else(|| panic!("{name:?} is not a Spark 4 charset name"));
                assert_eq!(e.error_class(), ErrorClass::InvalidParameterValueCharset);
                let text = e.to_string();
                assert!(
                    text.contains("`charset` in `CSVOptions`")
                        && text.contains(
                            "iso-8859-1, us-ascii, utf-16, utf-16be, utf-16le, utf-32, utf-8, but got"
                        ),
                    "{text}"
                );
            }
        }
    }
    let e = CsvOptions::new(&options(&json!({"encoding": "utf-16"})), false).expect_err("utf-16");
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    // Spark 3.5 (the profile's switch) and `spark.sql.legacy.javaCharsets` take Java's aliases.
    for conf in [
        json!({"krishiv.io.text.javaCharsets": "true"}),
        json!({"spark.sql.legacy.javaCharsets": "true"}),
    ] {
        let o = options_under(&json!({"encoding": "latin1"}), &conf);
        let parsed = CsvOptions::new(&o, false).expect("a Java alias");
        assert_eq!(parsed.charset, Charset::Latin1, "{conf}");
        let o = options_under(&json!({"encoding": "EBCDIC"}), &conf);
        let e = CsvOptions::new(&o, false).expect_err("a charset Krishiv has no decoder for");
        assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    }
}

/// The rows of a multi-line file with a header, `|` between values and NULL spelt out.
fn multi_line(content: &str) -> Vec<String> {
    let o = options(&json!({"header": "true", "multiLine": "true", "comment": "#"}));
    let batches = read(
        content.as_bytes(),
        &o,
        &ScanRequest::all(ddl("id string, name string")),
    )
    .expect("read");
    rows_of(&batches)
        .into_iter()
        .map(|r| {
            r.into_iter()
                .map(|v| v.unwrap_or_else(|| "NULL".to_owned()))
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

#[test]
fn a_multi_line_file_ends_records_with_its_first_line_ending() {
    let cases: [(&str, &[&str]); 14] = [
        (
            "id,name\n1,a\n2,b\r\n3,c\r4,d\n",
            &["1|a", "2|b\r", "3|c\r4"],
        ),
        ("id,name\r\n1,a\n2,b\r\n3,c\r4,d\r\n", &["1|a\n2", "3|c\r4"]),
        ("id,name\r1,a\n2,b\r\n3,c\r4,d\r", &["1|a\n2", "3|c", "4|d"]),
        ("id,name\n1,\"a\r\n\"\r\n2,b\n", &["1|a\r\n", "2|b"]),
        (
            "id,name\r\n1,\"a\r\nb\"\r\n2,\"c\nd\"\r\n3,\"e\rf\"\r\n4,g\r\n",
            &["1|a\nb", "2|c\nd", "3|e\rf", "4|g"],
        ),
        (
            "id,name\r1,\"a\r\nb\"\r2,\"c\nd\"\r3,\"e\rf\"\r4,g\r",
            &["1|a\n\nb", "2|c\nd", "3|e\nf", "4|g"],
        ),
        (
            "id,name\n1,\"a\r\nb\"\n2,\"c\nd\"\n3,\"e\rf\"\n4,g\n",
            &["1|a\r\nb", "2|c\nd", "3|e\rf", "4|g"],
        ),
        // The first line ending counts even inside quotes.
        ("id,\"na\r\nme\"\n1,a\n2,b\n", &["1|a\n2"]),
        (
            "id,name\r\n\n1,a\r\n\r\n\r2,b\r\n\n\n3,c\r\n",
            &["1|a", "\r2|b", "3|c"],
        ),
        ("id,name\n\r\n1,a\n\r2,b\n", &["\r|NULL", "1|a", "\r2|b"]),
        (
            "id,name\n1,\"a\"\r\n2,\"b\" \r\n3,c\n",
            &["1|a", "2|b", "3|c"],
        ),
        ("id,name\r\n1,\"a\"\n2,b\r\n3,c\r\n", &["1|a", "2|b", "3|c"]),
        ("id,name\r1,\"a\"\n2,b\r3,c\r", &["1|a", "2|b", "3|c"]),
        ("id,name\r1,a\r\n2,b\r#x\r\n3,c\r", &["1|a", "2|b", "3|c"]),
    ];
    for (content, want) in cases {
        assert_eq!(multi_line(content), want, "{content:?}");
    }
}

#[test]
fn multi_line_inference_splits_the_header_the_same_way() {
    let o = options(&json!({"header": "true", "multiLine": "true"}));
    let schema = infer(b"id,\"na\r\nme\"\n1,a\n2,b\n", &o).expect("infer");
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["id", "na\nme"]);
}

/// Spark 4.2.0 (`spark.read.schema("a int, b bigint, c decimal(5,2)").csv`, ANSI on and off) reads
/// a number with Java's `Integer.parseInt` / `Long.parseLong` / `BigDecimal(String)`, which walk
/// UTF-16 units with `Character.digit`: any BMP decimal digit counts (Arabic-Indic `٣`, full-width
/// `７`), a digit outside the Basic Multilingual Plane (`𝟙`, two surrogates) is none, so the row
/// is NULL in every column.
#[test]
fn numbers_read_bmp_unicode_digits_and_not_supplementary_ones() {
    let text = "a,b,c\n٣,١٢,٣.٥\n𝟙,𝟙,𝟙\n７,７,７\n";
    for ansi in ["false", "true"] {
        let o = options_under(
            &json!({"header": "true"}),
            &json!({"spark.sql.ansi.enabled": ansi}),
        );
        let got = read(
            text.as_bytes(),
            &o,
            &ScanRequest::all(ddl("a int, b bigint, c decimal(5,2)")),
        )
        .expect("read");
        let want = |r: [Option<&str>; 3]| r.map(|v| v.map(str::to_owned)).to_vec();
        assert_eq!(
            rows_of(&got),
            vec![
                want([Some("3"), Some("12"), Some("3.50")]),
                want([None, None, None]),
                want([Some("7"), Some("7"), Some("7.00")]),
            ],
            "ansi {ansi}"
        );
    }
}
