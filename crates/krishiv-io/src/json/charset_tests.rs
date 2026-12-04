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

/// `text` as UTF-32 in one byte order, with or without a byte order mark.
fn utf32(text: &str, little: bool, bom: bool) -> Vec<u8> {
    let codes = bom
        .then_some('\u{feff}')
        .into_iter()
        .chain(text.chars())
        .map(u32::from);
    if little {
        codes.flat_map(u32::to_le_bytes).collect()
    } else {
        codes.flat_map(u32::to_be_bytes).collect()
    }
}

fn detected() -> crate::options::FormatOptions {
    options(&serde_json::json!({"multiLine": "true"}))
}

fn rows(bytes: &[u8]) -> Vec<Vec<Option<String>>> {
    let got = read(bytes, &detected(), &ScanRequest::all(schema())).expect("read");
    rows_of(&got)
}

/// Spark 4.3.0 without `encoding` (probe `2026-12-02-s4-r-3-json-detect-probe.scala`).
#[test]
fn a_file_without_an_encoding_is_detected() {
    let want = vec![
        vec![Some("1".to_owned()), Some("x\ny".to_owned())],
        vec![Some("2".to_owned()), Some("é€😀".to_owned())],
    ];
    for little in [false, true] {
        for bom in [false, true] {
            for bytes in [utf16(ARRAY, little, bom), utf32(ARRAY, little, bom)] {
                assert_eq!(rows(&bytes), want, "{little} {bom}");
                let got = infer(&bytes, &detected()).expect("infer");
                assert_eq!(got, schema(), "{little} {bom}");
            }
            // An incomplete last unit after the value is not read.
            let mut tail = utf32(ARRAY, little, bom);
            tail.extend([0, 0]);
            assert_eq!(rows(&tail), want, "{little} {bom}");
        }
    }
}

#[test]
fn what_detection_refuses_is_corrupt() {
    let null_row = vec![vec![None, None]];
    let marked = |m: &[u8], b: Vec<u8>| [m.to_vec(), b].concat();
    let cases = [
        // Two marks, and the two UCS-4 orders Jackson refuses.
        marked(b"\xfe\xff", utf16(ARRAY, false, true)),
        marked(b"\xff\xfe", utf16(ARRAY, true, true)),
        marked(b"\0\0\xfe\xff", utf32(ARRAY, false, true)),
        marked(b"\xef\xbb\xbf", marked_utf8()),
        marked(b"\0\0\xff\xfe", utf32(ARRAY, true, false)),
        marked(b"\xfe\xff\0\0", utf32(ARRAY, false, false)),
        b"\0\0{\0\0\0}\0".to_vec(),
        b"\0{\0\0\0}\0\0".to_vec(),
        // A UTF-32 value above U+10FFFF, after the first value too.
        marked(&utf32("{\"a\":1}", false, false), b"\0\x11\0\0".to_vec()),
        // Files shorter than a mark and a value.
        b"\xfe\xff".to_vec(),
        b"\xef\xbb\xbf".to_vec(),
        b"\0\x001".to_vec(),
        b"\0{\0".to_vec(),
        b"{\0}".to_vec(),
        b"\0".to_vec(),
        b"{".to_vec(),
    ];
    for bytes in cases {
        assert_eq!(rows(&bytes), null_row, "{bytes:?}");
    }
    assert!(rows(b"").is_empty());
    assert_eq!(rows(b"{} "), null_row);
    assert_eq!(rows(&utf16("{}", true, false)), null_row);
}

#[test]
fn detected_surrogates_read_as_spark() {
    let json = |mid: &[u8], wide: fn(&str) -> Vec<u8>| {
        [wide("{\"a\":1,\"b\":\"x"), mid.to_vec(), wide("y\"}")].concat()
    };
    let be16: fn(&str) -> Vec<u8> = |t| utf16(t, false, false);
    let le16: fn(&str) -> Vec<u8> = |t| utf16(t, true, false);
    let be32: fn(&str) -> Vec<u8> = |t| utf32(t, false, false);
    let le32: fn(&str) -> Vec<u8> = |t| utf32(t, true, false);
    for (bytes, b) in [
        (json(b"\xd8\0", be16), "x\u{fffd}"),
        (json(b"\0\xd8", le16), "x\u{fffd}"),
        (json(b"\xdc\0", be16), "x\u{fffd}y"),
        (json(b"\xd8\x3d\xde\0", be16), "x\u{1f600}y"),
        (json(b"\0\0\xd8\0", be32), "x?y"),
        (json(b"\0\xd8\0\0", le32), "x?y"),
        (json(b"\0\0\xdc\0", be32), "x?y"),
        (json(b"\0\0\xd8\x3d\0\0\xde\0", be32), "x\u{1f600}y"),
        (json(b"\0\x01\xf6\0", be32), "x\u{1f600}y"),
    ] {
        assert_eq!(rows(&bytes), [[Some("1".to_owned()), Some(b.to_owned())]]);
    }
    // Above U+10FFFF inside a string.
    assert_eq!(rows(&json(b"\0\x11\0\0", be32)), [[None, None]]);
}

#[test]
fn a_detected_files_corrupt_record_is_its_bytes() {
    let bad = "[{\"a\":\"q\",\"b\":\"y\"}]";
    let nuls: String = bad.chars().flat_map(|c| ['\0', c]).collect();
    let req = ScanRequest::all(ddl("a bigint, b string, _corrupt_record string"));
    let got = read(&utf16(bad, false, false), &detected(), &req).expect("read");
    assert_eq!(rows_of(&got), [[None, Some("y".to_owned()), Some(nuls)]]);
}

/// With a corrupt column shown, a record that reads is still converted from
/// its decoded text: an object or a list read into a string column is its
/// own text, as in a UTF-8 file (review of #1140: the spans of the decoded
/// text were taken from the file's bytes read as UTF-8).
#[test]
fn a_nested_value_read_as_a_string_is_its_text_with_a_corrupt_column() {
    let text = "{\"a\":1,\"b\":{\"x\":[1,\"é\"]}}";
    let list = "[{\"a\":2,\"b\":[{\"y\":\"€\"},null]}]";
    let req = ScanRequest::all(ddl("a bigint, b string, _corrupt_record string"));
    for doc in [text, list] {
        let want = rows_of(&read(doc.as_bytes(), &opts("UTF-8", true), &req).expect("utf-8"));
        assert!(want.iter().all(|r| r[2].is_none()), "{doc}: {want:?}");
        for (bytes, encoding) in [
            (utf16(doc, false, false), "UTF-16BE"),
            (utf16(doc, true, false), "UTF-16LE"),
            (utf16(doc, true, true), "UTF-16"),
            (utf32(doc, false, false), "UTF-32"),
        ] {
            let got = read(&bytes, &opts(encoding, true), &req).expect("read");
            assert_eq!(rows_of(&got), want, "{doc} {encoding}");
        }
    }
}
