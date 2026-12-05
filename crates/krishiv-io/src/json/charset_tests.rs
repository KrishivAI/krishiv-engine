// SPDX-License-Identifier: Apache-2.0
//! JSON files in UTF-16 (S4-R-3), as Spark 4.3.0 reads them (probe
//! `research/qa/probes/2026-12-02-s4-r-3-utf16-probe.scala` in
//! krishiv-internal): with `multiLine` the file is one document decoded
//! whole; a wrong byte order leaves only the corrupt column. Without
//! `multiLine` Spark refuses `UTF-16`/`UTF-32` and asks `UTF-16LE`/`BE` for
//! a `lineSep`; both are refused here with Spark's messages.

use std::sync::Arc;

use bytes::Bytes;
use krishiv_common::error::ErrorClass;

use super::JsonFormat;
use super::options::JsonOptions;
use super::tests::{ddl, infer, options, read, rows_of, slice};
use crate::csv::charset_tests::utf16;
use crate::format::{Decoder, FileFormat, FileMetadata, Step};
use crate::io::ByteRange;
use crate::request::ScanRequest;
use crate::text::{Charset, TextMetadata};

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
    let req = ScanRequest::all(ddl("a bigint, b string, _corrupt_record string"));
    let all = |bytes: &[u8]| rows_of(&read(bytes, &detected(), &req).expect("read"));
    for bytes in cases {
        let raw = String::from_utf8_lossy(&bytes).into_owned();
        assert_eq!(all(&bytes), [[None, None, Some(raw)]], "{bytes:?}");
        let e = infer(&bytes, &detected()).expect("infer");
        assert_eq!(names(&e), ["_corrupt_record"], "{bytes:?}");
    }
    assert!(rows(b"").is_empty());
    assert_eq!(all(b"{} "), [[None, None, None]]);
    assert_eq!(all(&utf16("{}", true, false)), [[None, None, None]]);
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

/// Bytes that are not UTF-8 in a whole file without `encoding`, as Spark
/// 4.3.0 (probe `2026-12-02-s4-r-3-json-utf8-probe.scala`).
#[test]
fn malformed_utf8_reads_as_jackson() {
    let read_as = |json: &[u8], columns: &str| {
        let got = read(json, &detected(), &ScanRequest::all(ddl(columns))).expect("read");
        rows_of(&got)
    };
    let columns = "a bigint, b string, _corrupt_record string";
    let field = |v: &[u8]| [b"{\"a\":1,\"b\":\"", v, b"\",\"c\":2}"].concat();
    let unread = |v: &[u8]| [b"{\"a\":1,\"zz\":\"", v, b"\",\"b\":\"k\"}"].concat();
    let some = |s: &str| Some(s.to_owned());
    for (v, a, b, skipped) in [
        // A cut sequence takes the closing quote: the row reads on.
        (&b"c\xc3"[..], some("1"), None, false),
        (b"x\xe9", some("1"), None, false),
        (b"\xe2\x82", some("1"), None, false),
        (b"\xf0\x9f\x98", some("1"), None, false),
        (b"\xff", None, None, false),
        (b"x\xff", None, None, false),
        (b"x\xe9 au", None, None, false),
        (b"\x80", None, None, false),
        (b"\xc3\xc3", None, None, false),
        (b"\xf8", None, None, false),
        (b"\xff\\u0041", None, None, false),
        (b"\\\xc3\"", None, None, false),
        // What Jackson does not check.
        (b"x\xc0\x80y", some("1"), some("x\0y"), true),
        (b"x\xc0\xa2y", some("1"), some("x\"y"), true),
        (b"x\xe0\x80\xafy", some("1"), some("x/y"), true),
        (b"x\xf4\x90\x80\x80y", some("1"), some("x??y"), true),
        (b"x\xf7\xbf\xbf\xbfy", some("1"), some("x??y"), true),
        (b"x\xf0\x80\x80\xafy", some("1"), some("x\u{ffc0}?y"), true),
        (b"x\xed\xa0\x80y", None, None, true),
        (b"x\xed\xa0\xbd\xed\xb8\x80y", None, None, true),
    ] {
        let json = field(v);
        let corrupt = b
            .is_none()
            .then(|| Charset::Utf8.decode(&json).into_owned());
        let same = a == some("1") && b.is_some();
        let inferred = names(&infer(&json, &detected()).expect("infer"));
        assert_eq!(inferred.len() == 3, same, "{v:?} {inferred:?}");
        if !same {
            assert_eq!(inferred, ["_corrupt_record"], "{v:?}");
        }
        assert_eq!(read_as(&json, columns), [[a, b, corrupt]], "{v:?}");
        let json = unread(v);
        let want = if skipped {
            [some("1"), some("k"), None]
        } else {
            [None, None, Some(Charset::Utf8.decode(&json).into_owned())]
        };
        assert_eq!(read_as(&json, columns), [want], "{v:?}");
    }
    let pair = |json: &[u8]| {
        let mut row = read_as(json, "a bigint, b string").remove(0);
        (row.remove(0), row.remove(0))
    };
    for (json, a, b) in [
        (
            &b"{\"a\":1,\"b\":\"\xff,\"b\":\"z\"}"[..],
            some("1"),
            some("z"),
        ),
        (b"{\"a\":1,\"b\":\"\xff}", some("1"), None),
        (
            b"{\"b\":\"\xc3\",\"a\":7,\"b\":\"ok\"}",
            some("7"),
            some("ok"),
        ),
        (b"{\"a\":\"\xc3\",\"b\":\"k\"}", None, some("k")),
        (b"{\"a\":1,\"n\xc3\":2,\"b\":\"k\"}", None, None),
        (b"{\"a\":1,\"n\xed\xa0\x80\":2,\"b\":\"k\"}", None, None),
        (
            b"{\"a\":1,\"b\xc0\xa2\":2,\"b\":\"k\"}",
            some("1"),
            some("k"),
        ),
        (b"{\"a\":1,\"b\":\"k\"}\xff", some("1"), some("k")),
        (b"{\"a\":1,\xff\"b\":\"k\"}", None, None),
        (b"{\"a\":1,\"b\":\"\xc3", None, None),
        (b"\"\xc3\"", None, None),
        (b"{\"a\":1,\"b\":{\"x\":\"\xc3\"},\"a\":5}", some("1"), None),
        (
            b"[{\"a\":1,\"b\":\"k\"},{\"a\":2,\"b\":\"\xff\"}]",
            None,
            None,
        ),
    ] {
        assert_eq!(pair(json), (a, b), "{}", json.escape_ascii());
    }
    let json = b"[{\"a\":1,\"b\":\"k\"},{\"a\":2,\"b\":\"\xc3\"},{\"a\":3,\"b\":\"z\"}]";
    let raw = Some(Charset::Utf8.decode(json).into_owned());
    let row = |a: &str, b: Option<&str>| [some(a), b.map(str::to_owned), raw.clone()];
    assert_eq!(
        read_as(json, columns),
        [row("1", Some("k")), row("2", None), row("3", Some("z"))]
    );
    // An unselected column is skipped, not read.
    let got = read(
        b"{\"a\":1,\"b\":\"\xc3\"}",
        &detected(),
        &ScanRequest::all(ddl("a bigint, _corrupt_record string")),
    );
    assert_eq!(rows_of(&got.expect("read"))[0][0], None);
}

#[test]
fn malformed_utf8_in_nested_values() {
    use arrow_schema::{DataType, Field, Schema};
    let utf8 = |n: &str| Field::new(n, DataType::Utf8, true);
    let pair = vec![utf8("x"), Field::new("y", DataType::Int64, true)];
    let entry = vec![Field::new("key", DataType::Utf8, false), utf8("value")];
    let entries = Field::new("entries", DataType::Struct(entry.into()), false);
    let columns = std::sync::Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("s", DataType::Struct(pair.into()), true),
        Field::new("l", DataType::List(utf8("element").into()), true),
        Field::new("m", DataType::Map(entries.into(), false), true),
        utf8("t"),
    ]));
    let req = ScanRequest::all(columns);
    let nulls = |json: &[u8]| -> Vec<bool> {
        let got = read(json, &detected(), &req).expect("read");
        (0..5).map(|i| got[0].column(i).is_null(0)).collect()
    };
    for (json, want) in [
        (
            &b"{\"a\":1,\"s\":{\"x\":\"\xc3\",\"y\":3},\"t\":\"k\"}"[..],
            [false, false, true, true, false],
        ),
        (
            b"{\"a\":1,\"s\":{\"q\":\"\xc3\",\"y\":3},\"t\":\"k\"}",
            [false, true, true, true, true],
        ),
        (
            b"{\"a\":1,\"l\":[\"u\",\"\xc3\",\"w\"],\"t\":\"k\"}",
            [false, true, true, true, false],
        ),
        (
            b"{\"a\":1,\"m\":{\"k\":\"\xc3\",\"j\":\"v\"},\"t\":\"k\"}",
            [false, true, true, true, false],
        ),
        (
            b"{\"a\":1,\"s\":\"\xc3\",\"t\":\"k\"}",
            [false, true, true, true, false],
        ),
        (
            b"{\"a\":1,\"l\":\"\xc3\",\"t\":\"k\"}",
            [false, true, true, true, false],
        ),
        (b"{\"a\":1,\"t\":[\"\xff\"]}", [true; 5]),
    ] {
        assert_eq!(nulls(json), want, "{}", json.escape_ascii());
    } // The kept struct keeps its other child: `x` is null and `y` is 3; `a`
    // and `t` keep their values.
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    let got = read(
        b"{\"a\":1,\"s\":{\"x\":\"\xc3\",\"y\":3},\"t\":\"k\"}",
        &detected(),
        &req,
    )
    .expect("read");
    let s = got[0].column(1).as_struct();
    assert!(s.column(0).is_null(0));
    assert_eq!(s.column(1).as_primitive::<Int64Type>().value(0), 3);
    assert!(s.column(1).is_valid(0));
    assert_eq!(got[0].column(0).as_primitive::<Int64Type>().value(0), 1);
    assert_eq!(got[0].column(4).as_string::<i32>().value(0), "k");
}

/// The rows of one file under each of `(multiLine, encoding)`.
fn rows_under(json: &[u8], columns: &str, multi: bool, encoding: &str) -> Vec<Vec<Option<String>>> {
    let o = match encoding {
        "" => options(&serde_json::json!({"multiLine": multi.to_string()})),
        e => opts(e, multi),
    };
    rows_of(&read(json, &o, &ScanRequest::all(ddl(columns))).expect("read"))
}

const MODES: [(bool, &str); 4] = [(true, ""), (false, ""), (true, "UTF-8"), (false, "UTF-8")];

/// What a string column takes of a value that is not a string (probes
/// `2026-12-02-s4-r-3-json-text-probe.scala` and `-probe2.scala`).
#[test]
fn a_string_column_takes_other_values_as_spark() {
    for (value, compact) in [
        (
            r#"{ "x" : 1.0, "y":[ 1e2 ,"\u0041"] }"#,
            r#"{"x":1.0,"y":[100.0,"A"]}"#,
        ),
        (
            "[ 1.10, 1e-7, -0, -0.0, 1e400, 123456789012345678901234567890, 1.0E5 ]",
            r#"[1.1,1.0E-7,0,-0.0,"Infinity",123456789012345678901234567890,100000.0]"#,
        ),
        (
            r#"[ "\/", "\n\t\b\f\r", "\"", "\\", "\u0001", "😀", "é" ]"#,
            r#"["/","\n\t\b\f\r","\"","\\","\u0001","\uD83D\uDE00","é"]"#,
        ),
        (
            "[ null , true,false, {}, [ ], { } ]",
            "[null,true,false,{},[],{}]",
        ),
        (r#"{ "x" : 1, "x" : 2 }"#, r#"{"x":1,"x":2}"#),
        (
            "[ NaN , Infinity, -Infinity, +INF, -INF, +Infinity ]",
            r#"["NaN","Infinity","-Infinity","Infinity","-Infinity","Infinity"]"#,
        ),
        ("+INF", "\"Infinity\""),
        ("-INF", "\"-Infinity\""),
        ("{ 'x' : 'q' }", r#"{"x":"q"}"#),
        ("1.10", "1.1"),
        ("-0", "0"),
        ("1e400", "\"Infinity\""),
        (
            "1234567890.123456789012345678901234567890",
            "1.2345678901234567E9",
        ),
        ("true", "true"),
    ] {
        let json = format!("{{\"a\":1,\"b\":{value}}}");
        for (multi, encoding) in MODES {
            let b = if encoding.is_empty() { value } else { compact };
            assert_eq!(
                rows_under(json.as_bytes(), "a bigint, b string", multi, encoding),
                [[Some("1".to_owned()), Some(b.to_owned())]],
                "{value} {multi} {encoding}"
            );
        }
        let wide = utf16(&json, true, false);
        assert_eq!(
            rows_under(&wide, "a bigint, b string", true, "UTF-16LE"),
            [[Some("1".to_owned()), Some(compact.to_owned())]],
        );
        // Detected, the column is null and the record corrupt.
        let columns = "a bigint, b string, _corrupt_record string";
        let got = rows_under(&wide, columns, true, "").remove(0);
        assert_eq!(got[..2], [Some("1".to_owned()), None], "{value}");
        assert!(got[2].is_some(), "{value}");
    }
    for (json, b) in [
        ("{\"a\":1,\"b\":\"s\"}", Some("s".to_owned())),
        ("{\"a\":1,\"b\":null}", None),
    ] {
        let columns = "a bigint, b string, _corrupt_record string";
        let got = rows_under(&utf16(json, true, false), columns, true, "");
        assert_eq!(got, [[Some("1".to_owned()), b, None]]);
    }
}

/// Control characters and escapes that are none (the same probes).
#[test]
fn a_string_jackson_fails_in_reads_on() {
    let columns = "a bigint, b string, _corrupt_record string";
    let (one, z) = (Some("1".to_owned()), Some("z".to_owned()));
    let on = [one.clone(), z];
    let none = [None, None];
    for (json, want) in [
        ("{\"a\":1,\"b\":\"x\u{1},\"b\":\"z\"}", &on),
        ("{\"a\":1,\"b\":\"x\u{1}y,\"b\":\"z\"}", &none),
        ("{\"a\":1,\"b\":\"x\u{1}\"}", &none),
        ("{\"a\":1,\"zz\":\"\u{1},\"b\":\"z\"}", &none),
        ("{\"a\":1,\"n\u{1}\":2,\"b\":\"k\"}", &none),
        ("{\"a\":1,\"b\":'x\u{1},\"b\":\"z\"}", &none),
        ("{\"a\":1,\"b\":\"\\q,\"b\":\"z\"}", &on),
        ("{\"a\":1,\"b\":'\\q,\"b\":\"z\"}", &none),
        ("{\"a\":1,\"zz\":\"\\q,\"b\":\"z\"}", &none),
        ("{\"a\":1,\"b\":\"\\\u{1},\"b\":\"z\"}", &on),
        ("{\"a\":1,\"b\":\"\\é,\"b\":\"z\"}", &on),
        ("{\"a\":1,\"b\":\"\\u00z,\"b\":\"z\"}", &on),
        ("{\"a\":1,\"b\":\"\\u0\",\"b\":\"z\"}", &on),
        ("{\"a\":1,\"zz\":\"\\u0\",\"b\":\"z\"}", &none),
        ("{\"a\":1,\"b\":\"x\\u00zzy\"}", &none),
        ("{\"a\":\"\u{1},\"b\":\"k\"}", &[None, Some("k".to_owned())]),
        (
            "{\"a\":1,\"b\":{\"x\":\"\u{1},\"y\":\"z\"}}",
            &[one.clone(), None],
        ),
    ] {
        for (multi, encoding) in MODES {
            let row = [want[0].clone(), want[1].clone(), Some(json.to_owned())];
            let got = rows_under(json.as_bytes(), columns, multi, encoding);
            assert_eq!(got, [row], "{json:?} {multi} {encoding}");
        }
        let inferred = infer(json.as_bytes(), &detected()).expect("infer");
        assert_eq!(names(&inferred), ["_corrupt_record"], "{json:?}");
    }
    let json = "{\"a\":1,\"b\":\"\\u00é,\"b\":\"z\"}";
    for (multi, encoding) in MODES {
        let want = if encoding.is_empty() { &none } else { &on };
        let got = rows_under(json.as_bytes(), columns, multi, encoding).remove(0);
        assert_eq!(&got[..2], want, "{multi} {encoding}");
    }
    let name = "{\"a\":1,\"\\ud83d\":1,\"b\":\"k\"}".as_bytes();
    let got = rows_under(name, "a bigint, b string", true, "UTF-8");
    assert_eq!(got, [[one, Some("k".to_owned())]]);
    assert_eq!(
        rows_under(name, "a bigint, b string", true, ""),
        [[None, None]]
    );
}

/// Malformed bytes in lines, and in single-quoted strings (the same probes).
#[test]
fn malformed_bytes_in_lines_read_as_spark() {
    let columns = "a bigint, b string, _corrupt_record string";
    let row = |json: &[u8], multi: bool, encoding: &str| {
        rows_under(json, columns, multi, encoding).remove(0)
    };
    let raw = |json: &[u8]| Some(Charset::Utf8.decode(json).into_owned());
    let (one, z) = (Some("1".to_owned()), Some("z".to_owned()));
    let k = Some("k".to_owned());
    for (json, a, b) in [
        (&b"{\"a\":1,\"b\":\"\xff,\"b\":\"z\"}"[..], one.clone(), z),
        (b"{\"a\":1,\"b\":\"c\xc3\",\"c\":2}", one.clone(), None),
        (b"{\"a\":1,\"n\xc3\":2,\"b\":\"k\"}", None, None),
        (b"{\"a\":1,\"b\":\"x\xed\xa0\x80y\"}", None, None),
        (b"{\"a\":1,\"b\":'x\xff,\"b\":\"z\"}", None, None),
        (b"{\"a\":1,\"zz\":'x\xed\xa0\x80y',\"b\":\"k\"}", None, None),
    ] {
        for multi in [true, false] {
            let want = [a.clone(), b.clone(), raw(json)];
            assert_eq!(row(json, multi, ""), want, "{}", json.escape_ascii());
        }
        let whole = [None, None, raw(json)];
        assert_eq!(row(json, false, "UTF-8"), whole, "{}", json.escape_ascii());
    }
    let over = b"{\"a\":1,\"b\":\"x\xc0\xa2y\"}";
    assert_eq!(
        row(over, false, ""),
        [one.clone(), Some("x\"y".to_owned()), None]
    );
    let late = b"{\"a\":1,\"b\":\"k\"} \xff";
    assert_eq!(row(late, false, ""), [one.clone(), k.clone(), None]);
    assert_eq!(row(late, true, "UTF-8"), [one, k.clone(), None]);
    for encoding in ["UTF-8", "US-ASCII"] {
        let o = serde_json::json!({"encoding": encoding, "lineSep": "\n"});
        let req = ScanRequest::all(ddl(columns));
        for json in [&late[..], b"{\"a\":1,\"b\":\"x\xe9\"}"] {
            let got = rows_of(&read(json, &options(&o), &req).expect("read"));
            assert_eq!(got, [[None, None, raw(json)]], "{encoding}");
        }
        let two = b"{\"a\":1,\"b\":\"\xff\"}\n{\"a\":2,\"b\":\"k\"}";
        let got = rows_of(&read(two, &options(&o), &req).expect("read"));
        assert_eq!(got[1], [Some("2".to_owned()), k.clone(), None]);
        assert_eq!(got[0][..2], [None, None]);
    }
}

/// An encoded surrogate is one malformed sequence, whole or cut short (probes
/// `2026-12-02-s4-r-3-json-utf8-probe.scala` and `-json-text-probe5.scala`).
#[test]
fn an_encoded_surrogate_is_one_replacement_character() {
    let columns = "a bigint, b string, _corrupt_record string";
    for (v, shown) in [
        (&b"x\xed\xa0\x80y"[..], "x\u{fffd}y"),
        (b"\xed\xa0\xbd\xed\xb8\x80", "\u{fffd}\u{fffd}"),
        (b"x\xed\xa0\xbdy\xed\xb8\x80", "x\u{fffd}y\u{fffd}"),
        (b"x\xed\xa0y", "x\u{fffd}y"),
        (b"x\xedy", "x\u{fffd}y"),
        (b"\xed\xa0\xed\xa0\x80", "\u{fffd}\u{fffd}"),
        (b"\xed\xa0\x80\x80", "\u{fffd}\u{fffd}"),
        (b"\xed\xbf\xbf\xed\x9f\xbf", "\u{fffd}\u{d7ff}"),
        (b"x\xe0\x80\x80y", "x\u{fffd}\u{fffd}\u{fffd}y"),
        (b"x\xf4\x90\x80\x80y", "x\u{fffd}\u{fffd}\u{fffd}\u{fffd}y"),
    ] {
        let json = [b"{\"a\":1,\"b\":\"", v, b"\",\"c\":2}"].concat();
        let text = format!("{{\"a\":1,\"b\":\"{shown}\",\"c\":2}}");
        assert_eq!(Charset::Utf8.decoded_len(&json), text.len(), "{v:?}");
        // Without an `encoding`, Jackson's byte parser reads what it does not
        // check as its own characters (as in `malformed_utf8_reads_as_jackson`)
        // and fails the rest, which makes the corrupt record.
        let jackson = match v {
            b"x\xe0\x80\x80y" => Some("x\0y"),
            b"x\xf4\x90\x80\x80y" => Some("x??y"),
            _ => None,
        };
        for (multi, encoding) in MODES {
            let row = rows_under(&json, columns, multi, encoding).remove(0);
            let want = match (multi, encoding, jackson) {
                (true, "UTF-8", _) => [Some("1".to_owned()), Some(shown.to_owned()), None],
                (false, "UTF-8", _) | (_, _, None) => [None, None, Some(text.clone())],
                (_, _, Some(j)) => [Some("1".to_owned()), Some(j.to_owned()), None],
            };
            assert_eq!(row, want, "{v:?} {multi} {encoding}");
        }
    }
}

/// `allowNonNumericNumbers` (probe `2026-12-02-s4-r-3-json-text-probe4.scala`).
#[test]
fn non_numeric_numbers_read_as_jackson_reads_them() {
    let columns = "a double, f float, _corrupt_record string";
    for (token, value) in [
        ("+INF", Some("Infinity")),
        ("-INF", Some("-Infinity")),
        ("+Infinity", Some("Infinity")),
        ("-Infinity", Some("-Infinity")),
        ("Infinity", Some("Infinity")),
        ("INF", None),
        ("+NaN", None),
        ("-NaN", None),
        ("+1", None),
        ("+", None),
        ("+IN", None),
        ("-INFx", None),
        ("+INFINITY", None),
    ] {
        let json = format!("{{\"a\":{token},\"f\":{token}}}");
        for (multi, encoding) in MODES {
            let got = rows_under(json.as_bytes(), columns, multi, encoding).remove(0);
            let v = value.map(str::to_owned);
            let corrupt = value.is_none().then(|| json.clone());
            assert_eq!(got, [v.clone(), v, corrupt], "{token} {multi} {encoding}");
        }
        let off = options(&serde_json::json!({"allowNonNumericNumbers": "false"}));
        let got = read(json.as_bytes(), &off, &ScanRequest::all(ddl(columns))).expect("read");
        assert_eq!(rows_of(&got), [[None, None, Some(json)]], "{token}");
    }
    for columns in [
        "a bigint, _corrupt_record string",
        "a decimal(10,2), _corrupt_record string",
    ] {
        let json = "{\"a\":+INF}";
        assert_eq!(
            rows_under(json.as_bytes(), columns, false, ""),
            [[None, Some(json.to_owned())]]
        );
    }
}

/// A string that fails at its last character leaves its closing quote
/// behind: in a member a struct or map column reads, the columns before it
/// stay (probes `ctlS`, `ctlM` and `2026-12-02-s4-r-3-json-text-probe5.scala`).
#[test]
fn a_string_that_fails_at_its_end_cuts_the_record_in_a_struct_or_map() {
    use arrow_schema::{DataType, Field, Schema};
    let utf8 = |n: &str| Field::new(n, DataType::Utf8View, true);
    let pair = DataType::Struct(vec![utf8("x"), Field::new("y", DataType::Int64, true)].into());
    let map = |value: DataType| {
        let entry = vec![
            Field::new("key", DataType::Utf8View, false),
            Field::new("value", value, true),
        ];
        let entries = Field::new("entries", DataType::Struct(entry.into()), false);
        DataType::Map(Arc::new(entries), false)
    };
    let columns = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        utf8("b"),
        Field::new("s", pair.clone(), true),
        Field::new("m", map(DataType::Utf8View), true),
        Field::new(
            "l",
            DataType::List(Arc::new(Field::new("element", pair.clone(), true))),
            true,
        ),
        Field::new("ms", map(pair), true),
        utf8("t"),
        utf8("_corrupt_record"),
    ]));
    let rows = |json: &[u8], multi: bool, encoding: &str| {
        let o = match encoding {
            "" => options(&serde_json::json!({"multiLine": multi.to_string()})),
            e => opts(e, multi),
        };
        rows_of(&read(json, &o, &ScanRequest::all(Arc::clone(&columns))).expect("read"))
    };
    for (member, cut) in [
        (&b"\"s\":{\"x\":\"\x01\",\"y\":3}"[..], true),
        (b"\"s\":{\"x\":\"\x01\"}", true),
        (b"\"s\":{\"y\":3,\"x\":\"\x01\"}", true),
        (b"\"s\":{\"x\":\"\\q\",\"y\":3}", true),
        (b"\"s\":{\"x\":\"\x01\" ,\"y\":3}", true),
        (b"\"s\":{\"x\":\"\x01 \",\"y\":3}", true),
        (b"\"s\":{\"x\":\"\x01\",\"x\":\"w\"}", true),
        (b"\"s\":{\"y\":\"\x01\",\"x\":\"w\"}", true),
        (b"\"m\":{\"k\":\"\x01\",\"j\":\"v\"}", true),
        (b"\"l\":[{\"x\":\"\x01\",\"y\":3}]", true),
        (b"\"ms\":{\"k\":{\"x\":\"\x01\",\"y\":3}}", true),
        // `2026-12-02-s4-r-3-json-text-probe6` and
        // `2026-12-03-s4-r-3-json-arr-quote.scala`: a string field of a struct or map over an array
        // whose string fails at its end (`Sarr`, `Marr`, `Larr`, `MSarr`,
        // `Sarrobj`, `Sxobjarr`, `Sxobj`, `Sxobj2`, `Mobj`); a top-level column or a skipped member
        // over it loses the whole record (`barr`, `zzarr`).
        (b"\"s\":{\"x\":[\"\x01\",1],\"y\":3}", true),
        (b"\"m\":{\"k\":[\"\x01\",1],\"j\":\"v\"}", true),
        (b"\"l\":[{\"x\":[\"\x01\"]}]", true),
        (b"\"ms\":{\"k\":{\"x\":[\"\x01\"],\"y\":3}}", true),
        (b"\"s\":{\"x\":[{\"q\":\"\x01\"}],\"y\":3}", true),
        (b"\"s\":{\"x\":{\"q\":[\"\x01\"]},\"y\":3}", true),
        (b"\"s\":{\"x\":{\"q\":\"\x01\"},\"y\":3}", true),
        (b"\"s\":{\"x\":{\"q\":\"\x01\",\"r\":1},\"y\":3}", true),
        (b"\"m\":{\"k\":{\"q\":\"\x01\"},\"j\":\"v\"}", true),
        (b"\"b\":[\"\x01\",1]", false),
        (b"\"zz\":[\"\x01\",1]", false),
        (b"\"b\":{\"x\":\"\x01\",\"y\":3}", false),
        (b"\"s\":{\"zz\":\"\x01\",\"y\":3}", false),
        (b"\"s\":{\"zz\":{\"q\":\"\x01\",\"r\":1},\"y\":3}", false),
        (b"\"zz\":{\"q\":\"\x01\",\"r\":1}", false),
        (b"\"s\":{\"x\":\"\x01\"q,\"y\":3}", false),
        (b"\"s\":{\"x\":\"\x01\",\"y\":\"\x01\"}", false),
        (b"\"s\":{\"x\":\"foo\tbar\",\"y\":3}", false),
        (b"\"s\":{\"x\":\"k\x01\\\"\",\"y\":3}", false),
        (b"\"b\":\"\x01\",\"zz\":1", false),
        // `2026-12-03-s4-r-3-json-arr-quote-second.scala`: a second failed
        // string after the array one in the same struct or map loses the
        // record; one in a later list element or after a plain stray quote
        // in a nested object does not.
        (b"\"s\":{\"x\":[\"\x01\",\"\x01\"],\"y\":3}", false),
        (b"\"s\":{\"x\":[\"\x01\",[\"\x01\"]],\"y\":3}", false),
        (b"\"s\":{\"x\":[\"\x01\",1],\"y\":\"\x01\"}", false),
        (b"\"s\":{\"x\":[\"\x01\",1],\"y\":3,\"x\":\"\x01\"}", false),
        (b"\"m\":{\"k\":[\"\x01\",1],\"j\":\"\x01\"}", false),
        (b"\"m\":{\"k\":[\"\x01\",1],\"j\":[\"\x01\"]}", false),
        (
            b"\"ms\":{\"k\":{\"x\":[\"\x01\"],\"y\":3},\"k2\":{\"x\":\"\x01\"}}",
            false,
        ),
        (
            b"\"s\":{\"x\":{\"q\":\"\x01\",\"r\":\"\x01\"},\"y\":3}",
            false,
        ),
        (b"\"s\":{\"x\":{\"q\":\"\x01\"},\"y\":\"\x01\"}", true),
        (b"\"s\":{\"x\":{\"q\":\"\x01\"},\"x\":\"\x01\"}", true),
        (b"\"l\":[{\"x\":[\"\x01\"]},{\"x\":\"\x01\"}]", true),
        (b"\"s\":{\"x\":[1,\"\x01\"],\"y\":3}", true),
        (b"\"s\":{\"x\":[[\"\x01\"]],\"y\":3}", true),
        (b"\"s\":{\"x\":[\"\x01\"]}", true),
        (b"\"m\":{\"k\":[\"\x01\"]}", true),
        // `2026-12-03-s4-r-3-json-arr-quote-scope.scala`: an array string
        // counts against the later members of an object only when a member
        // reaches it through arrays alone (`F1*` kept, `K*`); in a map of
        // structs a cut value then a failed string in a later one loses the
        // record (`F2*`).
        (b"\"s\":{\"x\":{\"q\":[\"\x01\"]},\"y\":\"\x01\"}", true),
        (b"\"s\":{\"x\":{\"q\":[\"\x01\"]},\"x\":\"\x01\"}", true),
        (
            b"\"s\":{\"x\":{\"q\":[\"\x01\",1],\"r\":2},\"y\":\"\x01\"}",
            true,
        ),
        (b"\"s\":{\"x\":[{\"q\":[\"\x01\"]}],\"y\":\"\x01\"}", true),
        (b"\"m\":{\"k\":{\"q\":[\"\x01\"]},\"j\":\"\x01\"}", true),
        (b"\"m\":{\"k\":{\"q\":[\"\x01\"]},\"j\":[\"\x01\"]}", true),
        (b"\"s\":{\"x\":[{\"q\":\"\x01\"}],\"y\":\"\x01\"}", true),
        (b"\"m\":{\"k\":{\"q\":\"\x01\"},\"j\":\"\x01\"}", true),
        (b"\"l\":[{\"x\":[\"\x01\"]},{\"x\":[\"\x01\"]}]", true),
        (b"\"l\":[{\"x\":\"\x01\"},{\"x\":\"\x01\"}]", true),
        (b"\"s\":{\"x\":[\"\x01\",1],\"y\":\"z\"}", true),
        (b"\"ms\":{\"k\":{\"x\":\"\x01\"},\"k2\":{\"y\":3}}", true),
        (b"\"ms\":{\"k\":{\"x\":[\"\x01\"]},\"k2\":{\"y\":3}}", true),
        (b"\"s\":{\"x\":[[\"\x01\"]],\"y\":\"\x01\"}", false),
        (
            b"\"s\":{\"x\":{\"q\":[\"\x01\"],\"r\":\"\x01\"},\"y\":3}",
            false,
        ),
        (
            b"\"s\":{\"x\":{\"q\":\"\x01\",\"r\":[\"\x01\"]},\"y\":3}",
            false,
        ),
        (b"\"s\":{\"x\":[\"\x01\",1],\"y\":\"a\x01b\"}", false),
        (b"\"s\":{\"x\":[\"\x01\",1],\"zz\":\"\x01\"}", false),
        (b"\"m\":{\"k\":\"\x01\",\"j\":[\"\x01\"]}", false),
        (
            b"\"ms\":{\"k\":{\"x\":[\"\x01\"]},\"k2\":{\"x\":[\"\x01\"]}}",
            false,
        ),
        (b"\"s\":{\"x\":[\"a\x01b\",\"\x01\"],\"y\":3}", false),
        (
            b"\"ms\":{\"k\":{\"x\":\"\x01\"},\"k2\":{\"x\":\"\x01\"}}",
            false,
        ),
        (
            b"\"ms\":{\"k\":{\"x\":\"\x01\"},\"k2\":{\"x\":[\"\x01\"]}}",
            false,
        ),
        (
            b"\"ms\":{\"k\":{\"x\":\"\x01\"},\"k2\":{\"x\":\"a\x01b\"}}",
            false,
        ),
        (b"\"l\":[\"\x01\"]", false),
        // A field that is not a string does not copy the text.
        (b"\"s\":{\"y\":[\"\x01\"],\"x\":\"w\"}", false),
        (b"\"s\":{\"y\":[\"\x01\"]}", false),
        (b"\"s\":{\"x\":\"w\",\"y\":[\"\x01\"]}", false),
        (b"\"s\":{\"y\":{\"q\":\"\x01\"},\"x\":\"w\"}", false),
        // Spark 4.3.0 (review of #1155 at bff0c838e, rerun 12-04): a record
        // member whose string fails at its end is never read once the
        // record's converter ended in an earlier struct or map, so the
        // record is kept; the converter reading it loses the record.
        (b"\"s\":{\"x\":\"\x01\",\"y\":3},\"zz\":\"\x01\"", true),
        (b"\"s\":{\"y\":3,\"x\":\"\x01\"},\"zz\":\"\x01\"", true),
        (b"\"s\":{\"x\":\"\x01\"},\"b\":\"\x01\"", true),
        (b"\"s\":{\"x\":\"ok\",\"y\":\"\x01\"},\"b\":\"\x01\"", true),
        (b"\"m\":{\"k\":\"\x01\"},\"b\":\"\x01\"", true),
        (b"\"s\":{\"x\":\"\x01\"},\"zz\":{\"r\":\"\x01\"}", true),
        (b"\"zz\":\"\x01\"", false),
        (b"\"b\":\"\x01\",\"zz\":\"\x01\"", false),
        // Known difference ("A string that fails inside a nested value of a
        // JSON record"): Spark keeps this row, as it reads nothing after
        // the struct it was cut in; the broken literal stops the parse here.
        (b"\"s\":{\"x\":[\"\x01\",1],\"y\":3},\"zz\":tr", false),
        // `2026-12-04-s4-r-3-json-arr-quote-scope-depth.scala`: a failed
        // string inside a nested object ends what counts for the outer one
        // (`J1`-`J4`).
        (
            b"\"s\":{\"x\":[{\"q\":[\"\x01\"]},[\"\x01\"]],\"y\":\"\x01\"}",
            true,
        ),
        (
            b"\"s\":{\"x\":[{\"q\":\"\x01\"},[\"\x01\"]],\"y\":\"\x01\"}",
            true,
        ),
        (
            b"\"s\":{\"x\":[{\"q\":[\"\x01\"]},[\"\x01\"]],\"y\":3}",
            true,
        ),
        (
            b"\"m\":{\"k\":[{\"q\":[\"\x01\"]},[\"\x01\"]],\"j\":\"\x01\"}",
            true,
        ),
        // After a counted array string, a failed string in a later object
        // loses the record (`J5`, `J6`).
        (b"\"s\":{\"x\":[\"\x01\",{\"q\":\"\x01\"}],\"y\":3}", false),
        (
            b"\"s\":{\"x\":[\"\x01\",{\"q\":\"a\x01b\"}],\"y\":3}",
            false,
        ),
        // Spark reads nothing after the object `q`'s array failed in; here the
        // string that fails before its end stops the parse.
        (b"\"s\":{\"x\":{\"q\":[\"\x01\"]},\"y\":\"a\x01b\"}", false),
    ] {
        let json = [b"{\"a\":1,", member, b",\"t\":\"k\"}"].concat();
        let text = String::from_utf8(json.clone()).expect("UTF-8");
        for (multi, encoding) in MODES {
            let mut want = vec![None; 8];
            want[0] = cut.then(|| "1".to_owned());
            want[7] = Some(text.clone());
            assert_eq!(
                rows(&json, multi, encoding),
                [want],
                "{text} {multi} {encoding}"
            );
        }
        // In a top-level array the whole record is lost.
        let array = [b"[{\"a\":0},", &json[..], b"]"].concat();
        let mut want = vec![None; 8];
        want[7] = Some(format!("[{{\"a\":0}},{text}]"));
        assert_eq!(rows(&array, false, ""), [want], "{text}");
    }
    let byte = b"{\"a\":1,\"m\":{\"k\":\"\xff\",\"j\":\"v\"},\"t\":\"k\"}";
    for multi in [true, false] {
        let got = rows(byte, multi, "").remove(0);
        assert_eq!(
            got[..7],
            [Some("1".to_owned()), None, None, None, None, None, None]
        );
    }
}

/// A struct, list or map value cut by a string that fails at its end loses
/// the record when a later member, element or value holds a failed string
/// (`2026-12-03-s4-r-3-json-arr-quote-scope.scala`). Where Spark keeps the
/// record it also keeps the struct around the cut with the fields it read
/// (`[null,null]`, `[null,3]`), a known difference ("A string that fails
/// inside a nested value of a JSON record"): the column is null here.
#[test]
fn a_cut_struct_list_or_map_value_then_a_failed_string_loses_the_record() {
    use arrow_schema::{DataType, Field, Schema};
    let utf8 = |n: &str| Field::new(n, DataType::Utf8View, true);
    let int = |n: &str| Field::new(n, DataType::Int64, true);
    let pair = DataType::Struct(vec![utf8("x"), int("y")].into());
    let pairs = DataType::List(Arc::new(Field::new("element", pair.clone(), true)));
    let entry = vec![
        Field::new("key", DataType::Utf8View, false),
        Field::new("value", pairs.clone(), true),
    ];
    let entries = Field::new("entries", DataType::Struct(entry.into()), false);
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
    let strings = map(DataType::Utf8View);
    let columns = Arc::new(Schema::new(vec![
        int("a"),
        Field::new(
            "s3",
            DataType::Struct(vec![Field::new("l", pairs, true), int("y")].into()),
            true,
        ),
        Field::new(
            "s4",
            DataType::Struct(vec![Field::new("q", pair.clone(), true), int("y")].into()),
            true,
        ),
        Field::new("mls", DataType::Map(Arc::new(entries), false), true),
        Field::new("ms", map(pair.clone()), true),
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
    ]));
    for (member, kept) in [
        // `N1`
        (
            &b"\"s3\":{\"l\":[{\"x\":[\"\x01\"]},{\"x\":\"\x01\"}],\"y\":3}"[..],
            false,
        ),
        // `N2`
        (
            &b"\"s3\":{\"l\":[{\"x\":\"\x01\"},{\"x\":\"\x01\"}],\"y\":3}"[..],
            false,
        ),
        // `N3`
        (
            &b"\"s3\":{\"l\":[{\"x\":\"\x01\"},{\"y\":3}],\"y\":3}"[..],
            true,
        ),
        // `N4`
        (
            &b"\"s3\":{\"l\":[{\"x\":\"\x01\"}],\"y\":\"\x01\"}"[..],
            false,
        ),
        // `N5`
        (
            &b"\"s3\":{\"l\":[{\"x\":\"\x01\"},{\"x\":\"a\x01b\"}],\"y\":3}"[..],
            false,
        ),
        // `N6`
        (&b"\"s3\":{\"l\":[{\"x\":[\"\x01\"]}],\"y\":3}"[..], true),
        // `P1`
        (
            &b"\"s4\":{\"q\":{\"x\":\"\x01\"},\"y\":\"\x01\"}"[..],
            false,
        ),
        // `P2`
        (&b"\"s4\":{\"q\":{\"x\":\"\x01\"},\"y\":3}"[..], true),
        // `P3`
        (
            &b"\"s4\":{\"q\":{\"x\":[\"\x01\"]},\"y\":\"\x01\"}"[..],
            false,
        ),
        // `P4`
        (&b"\"s4\":{\"q\":{\"x\":[\"\x01\"]},\"y\":3}"[..], true),
        // `P5`
        (&b"\"s4\":{\"y\":3,\"q\":{\"x\":\"\x01\"}}"[..], true),
        // `P6`
        (
            &b"\"mls\":{\"k\":[{\"x\":\"\x01\"},{\"x\":\"\x01\"}]}"[..],
            false,
        ),
        // `P7`
        (
            &b"\"mls\":{\"k\":[{\"x\":\"\x01\"}],\"j\":[{\"x\":\"\x01\"}]}"[..],
            false,
        ),
        // `P8`
        (&b"\"mls\":{\"k\":[{\"x\":\"\x01\"}]}"[..], true),
        // `P9`
        (&b"\"s3\":{\"l\":[{\"x\":\"\x01\"}]}"[..], true),
        // `P10`
        (&b"\"s3\":{\"y\":3,\"l\":[{\"x\":\"\x01\"}]}"[..], true),
        // `P11`
        (
            &b"\"s3\":{\"l\":[{\"x\":\"\x01\",\"y\":2}],\"y\":3}"[..],
            true,
        ),
        // `2026-12-04-s4-r-3-json-arr-quote-scope-depth.scala`: a cut list of
        // lists or of maps inside a struct (`R1`-`R5`).
        // `R1`
        (
            &b"\"s6\":{\"l\":[[{\"x\":\"\x01\"},{\"x\":\"\x01\"}]],\"y\":3}"[..],
            false,
        ),
        // `R2`
        (
            &b"\"s6\":{\"l\":[[{\"x\":\"\x01\"}]],\"y\":\"\x01\"}"[..],
            false,
        ),
        // `R3`
        (
            &b"\"s6\":{\"l\":[[{\"x\":\"\x01\"}],[{\"x\":\"\x01\"}]],\"y\":3}"[..],
            false,
        ),
        // `R4`
        (
            &b"\"s5\":{\"l\":[{\"k\":\"\x01\"},{\"k\":\"\x01\"}],\"y\":3}"[..],
            false,
        ),
        // `R5`
        (
            &b"\"s5\":{\"l\":[{\"k\":\"\x01\"}],\"y\":\"\x01\"}"[..],
            false,
        ),
        // A cut that comes from an object in the text a string field copies
        // counts nowhere (`G1`-`G5`, `D4`-`D6`, `D10`, `D11`).
        // `G1`
        (
            &b"\"s4\":{\"q\":{\"x\":{\"z\":\"\x01\"}},\"y\":\"\x01\"}"[..],
            true,
        ),
        // `G2`
        (
            &b"\"s4\":{\"q\":{\"x\":{\"z\":[\"\x01\"]}},\"y\":\"\x01\"}"[..],
            true,
        ),
        // `G3`
        (
            &b"\"s3\":{\"l\":[{\"x\":{\"z\":\"\x01\"}},{\"x\":\"\x01\"}],\"y\":3}"[..],
            true,
        ),
        // `G4`
        (
            &b"\"ms\":{\"k\":{\"x\":{\"z\":\"\x01\"}},\"k2\":{\"x\":\"\x01\"}}"[..],
            true,
        ),
        // `G5`
        (
            &b"\"s7\":{\"m\":{\"k\":{\"q\":\"\x01\"}},\"y\":\"\x01\"}"[..],
            true,
        ),
        // `D4`
        (
            &b"\"s4\":{\"q\":{\"x\":[{\"z\":\"\x01\"}]},\"y\":\"\x01\"}"[..],
            true,
        ),
        // `D5`
        (
            &b"\"s3\":{\"l\":[{\"x\":[{\"z\":\"\x01\"}]},{\"x\":\"\x01\"}],\"y\":3}"[..],
            true,
        ),
        // `D6`
        (
            &b"\"l2\":[{\"q\":{\"x\":{\"z\":\"\x01\"}}},{\"q\":{\"x\":\"\x01\"}}]"[..],
            true,
        ),
        // `D10`
        (
            &b"\"s6\":{\"l\":[[{\"x\":{\"z\":\"\x01\"}}],[{\"x\":\"\x01\"}]],\"y\":3}"[..],
            true,
        ),
        // `D11`
        (
            &b"\"ms\":{\"k\":{\"x\":[{\"z\":\"\x01\"}]},\"k2\":{\"x\":\"\x01\"}}"[..],
            true,
        ),
        // A list column chains a cut element only when the cut is below the
        // element's own fields (`H1`, `D8` lost; `D1`-`D3` kept).
        // `H1`
        (
            &b"\"l2\":[{\"q\":{\"x\":\"\x01\"}},{\"q\":{\"x\":\"\x01\"}}]"[..],
            false,
        ),
        // `D8`
        (
            &b"\"l2\":[{\"q\":{\"x\":[\"\x01\"]}},{\"q\":{\"x\":\"\x01\"}}]"[..],
            false,
        ),
        // `D1`
        (&b"\"ll\":[[{\"x\":\"\x01\"}],[{\"x\":\"\x01\"}]]"[..], true),
        // `D2`
        (&b"\"ll\":[[{\"x\":\"\x01\"},{\"x\":\"\x01\"}]]"[..], true),
        // `D3`
        (&b"\"lm\":[{\"k\":\"\x01\"},{\"k\":\"\x01\"}]"[..], true),
        // These stay lost (`H2`-`H6`, `D7`).
        // `H2`
        (
            &b"\"mm\":{\"k\":{\"a\":\"\x01\"},\"j\":{\"a\":\"\x01\"}}"[..],
            false,
        ),
        // `H3`
        (
            &b"\"l2\":[{\"q\":{\"x\":\"\x01\"},\"y\":\"\x01\"}]"[..],
            false,
        ),
        // `H4`
        (
            &b"\"s7\":{\"m\":{\"k\":\"\x01\"},\"y\":\"\x01\"}"[..],
            false,
        ),
        // `H5`
        (
            &b"\"s3\":{\"l\":[{\"x\":[\"\x01\"]}],\"y\":\"\x01\"}"[..],
            false,
        ),
        // `H6`
        (
            &b"\"s4\":{\"q\":{\"x\":\"\x01\"},\"zz\":\"\x01\"}"[..],
            false,
        ),
        // `D7`
        (
            &b"\"s4\":{\"q\":{\"zz\":{\"r\":\"a\x01b\"}},\"y\":\"\x01\"}"[..],
            false,
        ),
        // Known difference ("A string that fails inside a nested value of a
        // JSON record"): Spark keeps `D9`, as it reads nothing after the list
        // it was cut in; here the string that fails before its end stops the
        // parse.
        (
            &b"\"ll\":[[{\"x\":\"\x01\"}],[{\"x\":\"a\x01b\"}]]"[..],
            false,
        ),
    ] {
        let json = [b"{\"a\":1,", member, b",\"t\":\"k\"}"].concat();
        let text = String::from_utf8(json.clone()).expect("UTF-8");
        for (multi, encoding) in MODES {
            let o = match encoding {
                "" => options(&serde_json::json!({"multiLine": multi.to_string()})),
                e => opts(e, multi),
            };
            let got = read(&json, &o, &ScanRequest::all(Arc::clone(&columns))).expect("read");
            let width = columns.fields().len();
            let mut want = vec![None; width];
            want[0] = kept.then(|| "1".to_owned());
            want[width - 1] = Some(text.clone());
            assert_eq!(rows_of(&got), [want], "{text} {multi} {encoding}");
        }
    }
}

/// The text and marks of a malformed file are built at the sizes reserved.
#[test]
fn the_marks_of_a_file_are_sized_before_they_are_built() {
    let bytes = [&b"a\xe9 b\xff c\xc0\x80\xed\xa0\x80\xf4\x90\x80\x80 \xe2\x82"[..]; 50].concat();
    let (text, marks) = super::utf8::decode(&bytes);
    assert_eq!(super::utf8::sizes(&bytes), (text.len(), marks.len()));
    assert_eq!(
        (text.capacity(), marks.capacity()),
        (text.len(), marks.len())
    );
    // The decoder asks for them with a step that needs no bytes.
    let json = [&b"{\"a\":1,\"b\":\""[..], &bytes, b"\"}"].concat();
    let m: Arc<dyn FileMetadata> = Arc::new(TextMetadata {
        size: json.len() as u64,
        codec: None,
    });
    let req = ScanRequest::all(ddl("a bigint, b string, _corrupt_record string"));
    let whole = ByteRange::whole(json.len() as u64);
    let units = JsonFormat
        .plan_units(m.as_ref(), &whole, &req)
        .expect("plan");
    let mut d = super::decode::JsonDecoder::new(&m, &units, &req, &detected()).expect("open");
    let mut peak = 0;
    loop {
        match d.step().expect("step") {
            Step::NeedData(ranges) if ranges.is_empty() => {
                let (text, marks) = super::utf8::sizes(&json);
                let size = text + marks * std::mem::size_of::<(usize, super::utf8::Mark)>();
                assert!(
                    d.buffered_bytes() >= json.len() + size,
                    "{}",
                    d.buffered_bytes()
                );
                // Without the push the step asks again.
                assert!(matches!(d.step(), Ok(Step::NeedData(r)) if r.is_empty()));
                peak = d.buffered_bytes();
                d.push(Vec::new()).expect("push");
            }
            Step::NeedData(ranges) => {
                let data = ranges.into_iter().map(|r| {
                    let bytes = Bytes::copy_from_slice(slice(&json, &r));
                    (r, bytes)
                });
                d.push(data.collect()).expect("push");
            }
            Step::Batch(_) => {}
            Step::Done => break,
        }
    }
    assert!(peak > 0 && d.buffered_bytes() < peak);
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

/// The field names of an inferred schema, in order.
fn names(schema: &arrow_schema::Schema) -> Vec<String> {
    schema.fields().iter().map(|f| f.name().clone()).collect()
}
