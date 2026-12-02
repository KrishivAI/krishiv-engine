// SPDX-License-Identifier: Apache-2.0
//! JSON files in UTF-16 (S4-R-3), as Spark 4.3.0 reads them (probe
//! `research/qa/probes/2026-12-02-s4-r-3-utf16-probe.scala` in
//! krishiv-internal): with `multiLine` the file is one document decoded
//! whole; a wrong byte order leaves only the corrupt column. Without
//! `multiLine` Spark refuses `UTF-16`/`UTF-32` and asks `UTF-16LE`/`BE` for
//! a `lineSep`; both are refused here with Spark's messages.

use krishiv_common::error::ErrorClass;

use super::options::JsonOptions;
use super::tests::{ddl, infer, options, read, rows_of};
use crate::csv::charset_tests::utf16;
use crate::request::ScanRequest;

const ARRAY: &str = "[{\"a\":1,\"b\":\"x\\ny\"},\n{\"a\":2,\"b\":\"é€😀\"}]\n";
const LINES: &str = "{\"a\":1,\"b\":\"é€😀\"}\n{\"a\":2,\"b\":\"z\"}\n";

fn opts(encoding: &str, multi_line: bool) -> crate::options::FormatOptions {
    options(&serde_json::json!({"multiLine": multi_line.to_string(), "encoding": encoding}))
}

fn schema() -> arrow_schema::SchemaRef {
    ddl("a bigint, b string")
}

#[test]
fn multi_line_utf16_reads_rows_as_spark() {
    let want = vec![
        vec![Some("1".to_owned()), Some("x\ny".to_owned())],
        vec![Some("2".to_owned()), Some("é€😀".to_owned())],
    ];
    for (bytes, encoding) in [
        (utf16(ARRAY, true, true), "UTF-16"),
        (utf16(ARRAY, false, false), "UTF-16"),
        (utf16(ARRAY, true, false), "UTF-16LE"),
        (utf16(ARRAY, false, false), "UTF-16BE"),
    ] {
        let o = opts(encoding, true);
        let got = read(&bytes, &o, &ScanRequest::all(schema())).expect("read");
        assert_eq!(rows_of(&got), want, "{encoding}");
        assert_eq!(infer(&bytes, &o).expect("infer"), schema(), "{encoding}");
    }
    // A JSON-lines file with multiLine is one document: its first object.
    let bytes = utf16(LINES, true, false);
    let got = read(&bytes, &opts("UTF-16LE", true), &ScanRequest::all(schema())).expect("read");
    assert_eq!(
        rows_of(&got),
        [vec![Some("1".to_owned()), Some("é€😀".to_owned())]]
    );
}

/// [`ARRAY`]'s shape in ASCII after a UTF-8 byte order mark.
fn marked_utf8() -> Vec<u8> {
    b"\xef\xbb\xbf[{\"a\":1,\"b\":\"x\"}]".to_vec()
}

#[test]
fn a_utf8_mark_is_dropped_only_without_an_encoding() {
    let o = options(&serde_json::json!({"multiLine": "true"}));
    let got = read(&marked_utf8(), &o, &ScanRequest::all(schema())).expect("read");
    assert_eq!(
        rows_of(&got),
        [[Some("1".to_owned()), Some("x".to_owned())]]
    );
}

#[test]
fn the_corrupt_record_is_the_files_bytes_as_utf8() {
    let want = ddl("a bigint, b string, _corrupt_record string");
    let marked = "\u{feff}[{\"a\":1,\"b\":\"x\"}]";
    let bad = "[{\"a\":\"q\",\"b\":\"y\"}]";
    let nuls: String = bad.chars().flat_map(|c| ['\0', c]).collect();
    for (bytes, encoding, row) in [
        (
            marked_utf8(),
            "UTF-8",
            [None, None, Some(marked.to_owned())],
        ),
        (
            marked_utf8(),
            "ISO-8859-1",
            [None, None, Some(marked.to_owned())],
        ),
        (
            utf16(bad, false, true),
            "UTF-16",
            [
                None,
                Some("y".into()),
                Some(format!("\u{fffd}\u{fffd}{nuls}")),
            ],
        ),
    ] {
        let got = read(
            &bytes,
            &opts(encoding, true),
            &ScanRequest::all(std::sync::Arc::clone(&want)),
        )
        .expect("read");
        assert_eq!(rows_of(&got), [row], "{encoding}");
    }
}

#[test]
fn wrong_byte_order_is_corrupt() {
    for (bytes, encoding) in [
        (utf16(ARRAY, true, false), "UTF-16"),
        (utf16(ARRAY, true, true), "UTF-16BE"),
        (utf16(ARRAY, false, false), "UTF-16LE"),
        // A named order keeps the byte order mark, which is not JSON.
        (utf16(ARRAY, true, true), "UTF-16LE"),
        (utf16(ARRAY, false, true), "UTF-16BE"),
        (utf16(&format!("\u{feff}{ARRAY}"), false, true), "UTF-16"),
        (marked_utf8(), "UTF-8"),
        (marked_utf8(), "ISO-8859-1"),
        (marked_utf8(), "US-ASCII"),
    ] {
        let got = infer(&bytes, &opts(encoding, true)).expect("infer");
        let names: Vec<_> = got.fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, ["_corrupt_record"], "{encoding}");
    }
}

#[test]
fn line_mode_refused_with_spark_messages() {
    for (encoding, line_sep, text) in [
        (
            "UTF-16",
            None,
            "The UTF-16 encoding must not be included in the denyList when multiLine is disabled",
        ),
        (
            "UTF-32",
            None,
            "The UTF-32 encoding must not be included in the denyList when multiLine is disabled",
        ),
        (
            "UTF-16LE",
            None,
            "The lineSep option must be specified for the UTF-16LE encoding",
        ),
        (
            "UTF-16BE",
            None,
            "The lineSep option must be specified for the UTF-16BE encoding",
        ),
        ("UTF-16LE", Some("\n"), "without multiLine"),
    ] {
        let mut o = serde_json::json!({"encoding": encoding});
        if let Some(sep) = line_sep {
            o["lineSep"] = sep.into();
        }
        let e = JsonOptions::new(&options(&o), false).expect_err("line mode");
        let msg = e.to_string();
        assert!(msg.contains(text), "{encoding}: {msg}");
        let class = if line_sep.is_some() {
            ErrorClass::KrishivUnsupportedFeature
        } else {
            ErrorClass::KrishivInvalidFormatOptionValue
        };
        assert_eq!(e.error_class(), class, "{encoding}");
    }
    let e = JsonOptions::new(&opts("UTF-16", true), true).expect_err("write");
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    let e = JsonOptions::new(&opts("utf16", true), false).expect_err("charset");
    assert_eq!(e.error_class(), ErrorClass::InvalidParameterValueCharset);
    assert!(e.to_string().contains("`JSONOptionsInRead`"), "{e}");
}
