// SPDX-License-Identifier: Apache-2.0
//! CSV files in UTF-16 and UTF-32 (S4-R-3), as Spark 4.3.0 reads them
//! (probe `research/qa/probes/2026-12-02-s4-r-3-utf16-probe.scala` in
//! krishiv-internal): with `multiLine` the file is decoded whole, `UTF-16`
//! by its byte order mark (big endian without one), `UTF-16LE`/`UTF-16BE` as
//! named; one leading U+FEFF of the text is dropped; without `multiLine` the read is
//! refused (Spark returns damaged rows).

use krishiv_common::error::ErrorClass;

use super::options::CsvOptions;
use super::tests::{ddl, infer, options, read, rows_of};
use crate::format::Encoder as _;
use crate::request::ScanRequest;

/// The bytes a CSV write of one string column `a` gives.
fn written(extra: &serde_json::Value, rows: &[&str]) -> Vec<u8> {
    let o = options(extra);
    let mut enc = super::encode::CsvEncoder::new(&ddl("a string"), &o).expect("encoder");
    let column = std::sync::Arc::new(arrow_array::StringViewArray::from(rows.to_vec()));
    let batch = arrow_array::RecordBatch::try_new(ddl("a string"), vec![column]).expect("batch");
    enc.write(&batch).expect("write");
    let mut out = enc.take_bytes().map(|b| b.to_vec()).unwrap_or_default();
    enc.write(&batch).expect("write");
    out.extend_from_slice(&Box::new(enc).finish().expect("finish").tail);
    out
}

#[test]
fn utf16_write_has_one_mark_and_an_encoded_line_separator() {
    let got = written(
        &serde_json::json!({"encoding": "UTF-16", "header": "true"}),
        &["é😀"],
    );
    assert_eq!(got, utf16("a\né😀\né😀\n", false, true));
    let got = written(
        &serde_json::json!({"encoding": "UTF-16LE", "lineSep": "|"}),
        &["x"],
    );
    assert_eq!(got, utf16("x|x|", true, false));
}

/// The probe's file: a quoted newline and a character outside the BMP.
const TEXT: &str = "a,b\n1,\"x\ny\"\n2,é€😀\n";

/// `text` as UTF-16 in one byte order, with or without a byte order mark.
pub(crate) fn utf16(text: &str, little: bool, bom: bool) -> Vec<u8> {
    let units = bom
        .then_some(0xFEFF_u16)
        .into_iter()
        .chain(text.encode_utf16());
    if little {
        units.flat_map(u16::to_le_bytes).collect()
    } else {
        units.flat_map(u16::to_be_bytes).collect()
    }
}

fn opts(encoding: &str, multi_line: bool) -> crate::options::FormatOptions {
    options(&serde_json::json!({
        "header": "true",
        "multiLine": multi_line.to_string(),
        "encoding": encoding,
    }))
}

fn schema() -> arrow_schema::SchemaRef {
    ddl("a string, b string")
}

fn want() -> Vec<Vec<Option<String>>> {
    vec![
        vec![Some("1".into()), Some("x\ny".into())],
        vec![Some("2".into()), Some("é€😀".into())],
    ]
}

#[test]
fn multi_line_utf16_reads_rows_as_spark() {
    let cases = [
        // (bytes, encoding): every pair Spark 4.3.0 reads cleanly.
        (utf16(TEXT, true, true), "UTF-16"),
        (utf16(TEXT, false, true), "UTF-16"),
        (utf16(TEXT, false, false), "UTF-16"),
        (utf16(TEXT, true, true), "UTF-16LE"),
        (utf16(TEXT, true, false), "utf-16le"),
        (utf16(TEXT, false, true), "UTF-16BE"),
        (utf16(TEXT, false, false), "UTF-16BE"),
    ];
    for (bytes, encoding) in cases {
        let o = opts(encoding, true);
        let got = read(&bytes, &o, &ScanRequest::all(schema())).expect("read");
        assert_eq!(rows_of(&got), want(), "{encoding}");
        let inferred = infer(&bytes, &o).expect("infer");
        let names: Vec<_> = inferred.fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, ["a", "b"], "{encoding}");
    }
}

#[test]
fn multi_line_utf32_reads_rows() {
    let mut be: Vec<u8> = TEXT
        .chars()
        .flat_map(|c| u32::from(c).to_be_bytes())
        .collect();
    let o = opts("UTF-32", true);
    let got = read(&be, &o, &ScanRequest::all(schema())).expect("read");
    assert_eq!(rows_of(&got), want());
    let mut le = vec![0xFF, 0xFE, 0, 0];
    le.extend(TEXT.chars().flat_map(|c| u32::from(c).to_le_bytes()));
    let got = read(&le, &o, &ScanRequest::all(schema())).expect("read");
    assert_eq!(rows_of(&got), want());
    // A partial last unit is one U+FFFD, as Java's decoder replaces it.
    be.extend([0, 0]);
    let got = read(&be, &o, &ScanRequest::all(schema())).expect("read");
    assert_eq!(rows_of(&got)[2], [Some("\u{fffd}".into()), None]);
}

#[test]
fn wrong_byte_order_is_one_column_and_no_rows() {
    // Spark: the whole file is one garbage header column and there are no
    // rows (no `,` or `\n` decodes in the wrong order).
    for (bytes, encoding) in [
        (utf16(TEXT, true, false), "UTF-16"),
        (utf16(TEXT, true, true), "UTF-16BE"),
        (utf16(TEXT, false, false), "UTF-16LE"),
    ] {
        let o = opts(encoding, true);
        assert_eq!(
            infer(&bytes, &o).expect("infer").fields().len(),
            1,
            "{encoding}"
        );
        let got = read(&bytes, &o, &ScanRequest::all(ddl("a string"))).expect("read");
        assert_eq!(rows_of(&got).len(), 0, "{encoding}");
    }
}

#[test]
fn utf16_read_needs_multi_line() {
    for encoding in ["UTF-16", "UTF-16LE", "UTF-16BE", "UTF-32"] {
        let e = CsvOptions::new(&opts(encoding, false), false).expect_err("line mode");
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{encoding}"
        );
    }
}

#[test]
fn unknown_charset_is_spark_error() {
    // Spark 4.3.0: `utf16` (a Java alias) is not among the valid charsets.
    let e = CsvOptions::new(&opts("utf16", true), false).expect_err("charset");
    assert_eq!(e.error_class(), ErrorClass::InvalidParameterValueCharset);
    let msg = e.to_string();
    assert!(msg.contains("`CSVOptions`"), "{msg}");
    assert!(
        msg.contains("iso-8859-1, us-ascii, utf-16, utf-16be, utf-16le, utf-32, utf-8"),
        "{msg}"
    );
}

#[test]
fn bytes_of_a_utf8_mark_are_utf16_data() {
    // U+BBEF U+00BF: the file's first bytes are EF BB BF.
    let o = options(&serde_json::json!({"multiLine": "true", "encoding": "UTF-16LE"}));
    let bytes = b"\xef\xbb\xbf\x00\x2c\x00\x61\x00\x0a\x00";
    let got = read(bytes, &o, &ScanRequest::all(ddl("a string, b string"))).expect("read");
    assert_eq!(
        rows_of(&got),
        [[Some("\u{bbef}\u{bf}".to_owned()), Some("a".to_owned())]]
    );
    assert_eq!(infer(bytes, &o).expect("infer").fields().len(), 2);
}

#[test]
fn a_lone_high_surrogate_takes_the_delimiter_after_it() {
    let o = options(&serde_json::json!({"multiLine": "true", "encoding": "UTF-16BE"}));
    let bytes = b"\xd8\x3d\x00\x2c\x00\x62\x00\x0a";
    assert_eq!(infer(bytes, &o).expect("infer").fields().len(), 1);
    let got = read(bytes, &o, &ScanRequest::all(ddl("a string"))).expect("read");
    assert_eq!(rows_of(&got), [[Some("\u{fffd}b".to_owned())]]);
}

/// An encoded surrogate (`ED A0 80`) in a UTF-8 file is one U+FFFD, as
/// Java's decoder makes it, in either line mode (Spark 4.2.0:
/// `a\uFFFDb` and `q\uFFFD`).
#[test]
fn an_encoded_surrogate_is_one_replacement_character() {
    let bytes = b"a\xed\xa0\x80b,1\n\"q\xed\xa0\x80\",2\n";
    for multi_line in ["false", "true"] {
        let o = options(&serde_json::json!({"multiLine": multi_line}));
        let got = read(bytes, &o, &ScanRequest::all(ddl("a string, b string"))).expect("read");
        assert_eq!(
            rows_of(&got),
            [
                [Some("a\u{fffd}b".to_owned()), Some("1".to_owned())],
                [Some("q\u{fffd}".to_owned()), Some("2".to_owned())],
            ],
            "multiLine {multi_line}"
        );
    }
}

/// Schema inference warns on a file that starts with a UTF-16 mark and is read as something else.
#[test]
fn a_utf16_mark_is_noticed_only_when_the_charset_is_another() {
    use super::infer::unread_utf16;
    use crate::text::Charset;
    for little in [true, false] {
        let marked = utf16(TEXT, little, true);
        assert!(unread_utf16(Charset::Utf8, &marked));
        for c in [Charset::Utf16, Charset::Utf16Le, Charset::Utf16Be] {
            assert!(!unread_utf16(c, &marked));
        }
        assert!(!unread_utf16(Charset::Utf8, &utf16(TEXT, little, false)));
    }
    assert!(!unread_utf16(Charset::Utf8, TEXT.as_bytes()));
    assert!(!unread_utf16(Charset::Utf8, b"\xFF"));
    assert!(!unread_utf16(Charset::Utf8, b"\xFF\xFE\0\0a\0\0\0"));
}
