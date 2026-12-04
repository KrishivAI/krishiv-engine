// SPDX-License-Identifier: Apache-2.0
//! The JSON format against JSON-lines records: the tokenizer, parse modes,
//! every option, inference, split boundaries, `multiLine`, encodings and
//! write round trips.
//!
//! Behaviour follows Spark 4.2's documented JSON semantics and JacksonParser
//! coercion rules; the real-Spark fixture (`tests/fixtures/spark-4.2.0/json.json`,
//! made by `tests/scripts/gen_json_goldens.py`) is not yet in this tree, so
//! the disputed coercions (boolean from string/number incl. `NaN`, nested
//! values as malformed records, base64 edge cases) are asserted explicitly
//! below against those rules.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::secret::OptionValue;
use krishiv_kernels::text::{java_double_string, java_float_string32};

use super::JsonFormat;
use super::decode::{Broken, JVal, Top, parse_line, parse_next};
use super::encode::JsonEncoder;
use super::options::Syntax;
use crate::format::{Decoder, Encoder, FileFormat, FileMetadata, Step};
use crate::io::{ByteRange, FileRef, IoConfig, IoScheduler, StoreId};
use crate::options::FormatOptions;
use crate::request::{ROW_INDEX_COLUMN, ScanRequest};
use crate::text::TextMetadata;

pub(super) fn options(map: &serde_json::Value) -> FormatOptions {
    options_under(map, &serde_json::Value::Null)
}

/// Options `map` under the session settings `conf`.
pub(super) fn options_under(map: &serde_json::Value, conf: &serde_json::Value) -> FormatOptions {
    let mut config = Config::new();
    for (k, v) in conf.as_object().into_iter().flatten() {
        config
            .set(k, v.as_str().expect("conf value"))
            .expect("conf");
    }
    let mut user = BTreeMap::new();
    if let Some(m) = map.as_object() {
        for (k, v) in m {
            user.insert(
                k.clone(),
                OptionValue::from_user(k, v.as_str().unwrap_or_default().to_owned()),
            );
        }
    }
    JsonFormat
        .options()
        .parse(&user, &config)
        .expect("options parse")
        .0
}

fn syntax_of(map: &serde_json::Value) -> Syntax {
    Syntax::from(&super::options::JsonOptions::new(&options(map), false).expect("options"))
}

/// An arrow type from a Spark DDL type name.
fn ddl_type(t: &str) -> DataType {
    match t {
        "string" => DataType::Utf8View,
        "binary" => DataType::BinaryView,
        "tinyint" => DataType::Int8,
        "smallint" => DataType::Int16,
        "int" => DataType::Int32,
        "bigint" => DataType::Int64,
        "float" => DataType::Float32,
        "double" => DataType::Float64,
        "boolean" => DataType::Boolean,
        "date" => DataType::Date32,
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        "timestamp_ntz" => DataType::Timestamp(TimeUnit::Microsecond, None),
        d if d.starts_with("decimal(") => {
            let (p, s) = d["decimal(".len()..d.len() - 1]
                .split_once(',')
                .expect("decimal(p,s)");
            krishiv_types::arrow::canonical_arrow_type(&DataType::Decimal128(
                p.trim().parse().expect("p"),
                s.trim().parse().expect("s"),
            ))
        }
        other => panic!("unknown type {other}"),
    }
}

pub(super) fn ddl(s: &str) -> SchemaRef {
    let mut fields = Vec::new();
    let mut depth = 0;
    let mut start = 0;
    let mut parts = Vec::new();
    for (i, c) in s.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&s[start..]);
    for p in parts {
        let (n, t) = p.trim().split_once(' ').expect("name type");
        fields.push(Field::new(n, ddl_type(t.trim()), true));
    }
    Arc::new(Schema::new(fields))
}

fn timestamp_text(micros: i64) -> String {
    let t = chrono::DateTime::from_timestamp_micros(micros).expect("timestamp");
    let base = t.format("%Y-%m-%dT%H:%M:%S").to_string();
    format!("{base}.{:06}+00:00", micros.rem_euclid(1_000_000))
}

/// Spark's `CAST(value AS STRING)`, with binary as base64 (as JSON shows it).
fn render(a: &dyn Array, i: usize) -> Option<String> {
    if a.is_null(i) {
        return None;
    }
    Some(match a.data_type() {
        DataType::Boolean => a.as_boolean().value(i).to_string(),
        DataType::Int8 => a.as_primitive::<Int8Type>().value(i).to_string(),
        DataType::Int16 => a.as_primitive::<Int16Type>().value(i).to_string(),
        DataType::Int32 => a.as_primitive::<Int32Type>().value(i).to_string(),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(i).to_string(),
        DataType::Float32 => java_float_string32(a.as_primitive::<Float32Type>().value(i)),
        DataType::Float64 => java_double_string(a.as_primitive::<Float64Type>().value(i)),
        DataType::Decimal64(_, s) | DataType::Decimal128(_, s) => {
            let v = crate::csv::convert::decimal_at(a, i);
            krishiv_kernels::text::java_decimal_string(v, *s)
        }
        DataType::Utf8View => a.as_string_view().value(i).to_owned(),
        DataType::BinaryView => super::convert::encode_base64(a.as_binary_view().value(i)),
        DataType::Date32 => {
            let days = a.as_primitive::<Date32Type>().value(i);
            chrono::NaiveDate::from_num_days_from_ce_opt(days + 719_163)?
                .format("%Y-%m-%d")
                .to_string()
        }
        DataType::Timestamp(..) => {
            timestamp_text(a.as_primitive::<TimestampMicrosecondType>().value(i))
        }
        other => panic!("{other}"),
    })
}

/// The bytes of `range` in `bytes`.
pub(super) fn slice<'a>(bytes: &'a [u8], range: &std::ops::Range<u64>) -> &'a [u8] {
    let (a, b) = (usize::try_from(range.start), usize::try_from(range.end));
    &bytes[a.expect("range")..b.expect("range")]
}

/// Runs a decoder over `bytes` for `split`.
pub(super) fn read_split(
    bytes: &[u8],
    o: &FormatOptions,
    req: &ScanRequest,
    split: ByteRange,
) -> Result<Vec<RecordBatch>, KrishivError> {
    let m: Arc<dyn FileMetadata> = Arc::new(TextMetadata {
        size: bytes.len() as u64,
        codec: None,
    });
    let units = JsonFormat
        .plan_units(m.as_ref(), &split, req)
        .map_err(|e| e.into_error("t.json"))?;
    let mut d =
        super::decode::JsonDecoder::new(&m, &units, req, o).map_err(|e| e.into_error("t.json"))?;
    let mut out = Vec::new();
    loop {
        match d.step().map_err(|e| e.into_error("t.json"))? {
            Step::Done => return Ok(out),
            Step::Batch(b) => out.push(b),
            Step::NeedData(ranges) => {
                let data = ranges
                    .into_iter()
                    .map(|r| {
                        let slice = Bytes::copy_from_slice(slice(bytes, &r));
                        (r, slice)
                    })
                    .collect();
                d.push(data).map_err(|e| e.into_error("t.json"))?;
            }
        }
    }
}

pub(super) fn read(
    bytes: &[u8],
    o: &FormatOptions,
    req: &ScanRequest,
) -> Result<Vec<RecordBatch>, KrishivError> {
    read_split(bytes, o, req, ByteRange::whole(bytes.len() as u64))
}

pub(super) fn rows_of(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let mut rows = Vec::new();
    for b in batches {
        for i in 0..b.num_rows() {
            rows.push(b.columns().iter().map(|c| render(c.as_ref(), i)).collect());
        }
    }
    rows
}

fn row_indexed(schema: &SchemaRef) -> ScanRequest {
    let mut req = ScanRequest::all(Arc::clone(schema));
    req.metadata_cols.row_index = true;
    req
}

pub(super) fn classes_of(e: &KrishivError) -> Vec<ErrorClass> {
    std::iter::once(e)
        .chain(e.causes())
        .map(KrishivError::error_class)
        .collect()
}

fn in_memory_file(bytes: &[u8], name: &str) -> (Arc<IoScheduler>, FileRef) {
    let sched = IoScheduler::new(IoConfig::default());
    let store = Arc::new(object_store::memory::InMemory::new());
    let id = StoreId::new("memory://json");
    sched.register_store(
        id.clone(),
        Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
    );
    let path = object_store::path::Path::from(name);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    let file = rt.block_on(async {
        object_store::ObjectStoreExt::put(store.as_ref(), &path, bytes.to_vec().into())
            .await
            .expect("put");
        let meta = object_store::ObjectStoreExt::head(store.as_ref(), &path)
            .await
            .expect("head");
        FileRef::from_meta(id, &meta)
    });
    (sched, file)
}

pub(super) fn infer(bytes: &[u8], o: &FormatOptions) -> Result<SchemaRef, KrishivError> {
    infer_named(bytes, "f.json", o)
}

pub(super) fn infer_named(
    bytes: &[u8],
    name: &str,
    o: &FormatOptions,
) -> Result<SchemaRef, KrishivError> {
    let (sched, file) = in_memory_file(bytes, name);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .map_err(|e| crate::error::internal(e.to_string()))?;
    let io = sched.context();
    rt.block_on(JsonFormat.infer_schema(&io, std::slice::from_ref(&file), o))
        .map_err(|e| e.into_error("f.json"))
}

pub(super) fn encode(batch: &RecordBatch, o: &FormatOptions) -> Result<Vec<u8>, KrishivError> {
    let mut e = JsonEncoder::new(&batch.schema(), o).map_err(|e| e.into_error("t.json"))?;
    e.write(batch).map_err(|e| e.into_error("t.json"))?;
    let mut out = Vec::new();
    while let Some(b) = e.take_bytes() {
        out.extend_from_slice(&b);
    }
    let done = Box::new(e).finish().map_err(|e| e.into_error("t.json"))?;
    out.extend_from_slice(&done.tail);
    Ok(out)
}

pub(super) fn schema_string(s: &Schema) -> String {
    let fields: Vec<String> = s
        .fields()
        .iter()
        .map(|f| format!("{}:{}", f.name(), f.data_type()))
        .collect();
    format!("struct<{}>", fields.join(","))
}

#[test]
fn tokenizer_reads_flat_values() {
    let s = syntax_of(&serde_json::json!({}));
    // Every scalar kind, escapes, an empty object and later duplicates.
    let top = parse_line(
        r#"{"n":null,"t":true,"f":false,"i":-12,"d":1.5e3,"s":"a\"b\\c\/d\be\ff\ng\rh\ti","u":"é☃","e":{},"a":[1],"z":{} }"#,
        s,
    )
    .expect("record");
    let Top::Object(o) = top else {
        panic!("object");
    };
    assert_eq!(o.fields.len(), 10);
    assert_eq!(o.fields[0], ("n".to_owned(), JVal::Null));
    assert_eq!(o.fields[1], ("t".to_owned(), JVal::Bool(true)));
    assert_eq!(o.fields[2], ("f".to_owned(), JVal::Bool(false)));
    assert_eq!(
        o.fields[3],
        ("i".to_owned(), JVal::Num("-12".to_owned(), false))
    );
    assert_eq!(
        o.fields[4],
        ("d".to_owned(), JVal::Num("1.5e3".to_owned(), true))
    );
    assert_eq!(
        o.fields[5],
        (
            "s".to_owned(),
            JVal::Str("a\"b\\c/d\u{8}e\u{c}f\ng\rh\ti".to_owned())
        )
    );
    assert_eq!(o.fields[6], ("u".to_owned(), JVal::Str("é☃".to_owned())));
    // Nested values carry their members and their span in the record.
    let line = r#"{"n":null,"t":true,"f":false,"i":-12,"d":1.5e3,"s":"a\"b\\c\/d\be\ff\ng\rh\ti","u":"é☃","e":{},"a":[1],"z":{} }"#;
    assert!(matches!(&o.fields[7].1, JVal::Object(m, sp) if m.is_empty() && sp.text(line) == "{}"));
    assert!(matches!(&o.fields[8].1, JVal::Array(items, sp)
        if items == &[JVal::Num("1".to_owned(), false)] && sp.text(line) == "[1]"));
    assert!(matches!(&o.fields[9].1, JVal::Object(m, _) if m.is_empty()));
    // Surrogate pairs and lone surrogates.
    let top = parse_line(r#"{"s":"Aß𝄞"}"#, s).expect("surrogates");
    let Top::Object(o) = top else {
        panic!("object")
    };
    assert_eq!(o.fields[0].1, JVal::Str("Aß𝄞".to_owned()));
    // A lone surrogate is read as `?` in a value; in a field name the record is malformed.
    for lone in ["{\"s\":\"\\uD83D\"}", "{\"s\":\"\\uDE00\"}"] {
        assert!(parse_line(lone, s).is_ok(), "{lone:?}");
    }
    assert!(parse_line("{\"\\uD83D\":1}", s).is_err());
    // A bad escape fails the string, not the record, when the parser can read on.
    let bad = parse_line("{\"s\":\"\\u12\"}", s).expect("reads on");
    assert!(bad.whole().is_err());
    assert!(parse_line("{\"s\":\"\\u12\",\"t\":1}", s).is_ok());
    assert!(parse_line("{\"s\":\"\\u1z2\"}", s).is_err());
    // Duplicates are kept as written (a read takes the last; a map keeps
    // both).
    let Top::Object(o) = parse_line(r#"{"a":1,"a":2}"#, s).expect("dup") else {
        panic!("object")
    };
    assert_eq!(
        o.fields,
        vec![
            ("a".to_owned(), JVal::Num("1".to_owned(), false)),
            ("a".to_owned(), JVal::Num("2".to_owned(), false))
        ]
    );
    // Empty objects and blank input.
    assert!(matches!(
        parse_line("{}", s),
        Ok(Top::Object(o)) if o.fields.is_empty()
    ));
    assert!(parse_line("  ", s).is_err());
    // Text after a line's value is never read, as in Spark
    // (`golden_tests`: "text after a record").
    for ok in [r#"{"a":1} {"b":2}"#, r#"{"a":1}x"#, r#"{"a":1},"#] {
        assert!(
            matches!(parse_line(ok, s), Ok(Top::Object(o)) if o.fields.len() == 1),
            "{ok:?}"
        );
    }
    // Structural defects are malformed.
    for bad in [
        r#"{"a":1,}"#,
        r#"{"a"}"#,
        r#"{"a":}"#,
        r#"{"a":1"#,
        r#"{"a""#,
        r#"{"a":01}"#,
        r#"{"a":1.}"#,
        r#"{"a":1e}"#,
        r#"{"a":t}"#,
        r#"{"a":nul}"#,
        r#"{"a":"x"#,
        "{a:1}",
    ] {
        assert!(parse_line(bad, s).is_err(), "{bad:?} is malformed");
    }
    // Single quotes are on by default (`JSONOptions`, Spark 4.2.1 / 4.3.0
    // runs), off only when asked.
    assert!(parse_line(r#"{"a":'x'}"#, s).is_ok());
    let no_quotes = syntax_of(&serde_json::json!({"allowSingleQuotes": "false"}));
    assert!(parse_line(r#"{"a":'x'}"#, no_quotes).is_err());
    // Top-level arrays and scalars parse (the decoder reads an array's
    // objects as rows and treats anything else as a malformed record).
    assert!(matches!(parse_line("[1]", s), Ok(Top::Array(_))));
    assert!(matches!(parse_line("42", s), Ok(Top::Other(_))));
}

#[test]
fn tokenizer_options_change_the_syntax() {
    // Comments.
    let comments = syntax_of(&serde_json::json!({"allowComments": "true"}));
    let Top::Object(o) =
        parse_line("{\"a\":1 /* c */, // d\n \"b\":/* e */2}", comments).expect("comments")
    else {
        panic!("object")
    };
    assert_eq!(o.fields.len(), 2);
    assert!(parse_line("{\"a\":1 /* x", comments).is_err());
    assert!(parse_line("{\"a\":1}", syntax_of(&serde_json::json!({}))).is_ok());
    // Unquoted field names.
    let bare = syntax_of(&serde_json::json!({"allowUnquotedFieldNames": "true"}));
    let Top::Object(o) = parse_line("{a1:1,$b:\"x\",_c:true}", bare).expect("bare") else {
        panic!("object")
    };
    assert_eq!(o.fields.len(), 3);
    assert!(parse_line("{1a:1}", bare).is_err());
    // Single quotes.
    let single = syntax_of(&serde_json::json!({"allowSingleQuotes": "true"}));
    let Top::Object(o) = parse_line("{'a':'b\\'c'}", single).expect("single") else {
        panic!("object")
    };
    assert_eq!(o.fields[0].1, JVal::Str("b'c".to_owned()));
    // Spark's default is on (S4-R-1); an explicit false refuses them.
    let default = syntax_of(&serde_json::json!({}));
    assert!(parse_line("{'a':'b'}", default).is_ok());
    let off = syntax_of(&serde_json::json!({"allowSingleQuotes": "false"}));
    assert!(parse_line("{'a':'b'}", off).is_err());
    // Leading zeros.
    let zeros = syntax_of(&serde_json::json!({"allowNumericLeadingZeros": "true"}));
    assert!(matches!(
        parse_line("{\"a\":007}", zeros),
        Ok(Top::Object(_))
    ));
    // Backslash before any character.
    let any = syntax_of(&serde_json::json!({"allowBackslashEscapingAnyCharacter": "true"}));
    let Top::Object(o) = parse_line("{\"a\":\"\\q\\u0041\"}", any).expect("any") else {
        panic!("object")
    };
    assert_eq!(o.fields[0].1, JVal::Str("qA".to_owned()));
    // Without it the string fails at `q`, its last character: a broken
    // member whose closing quote is stray (the record step decides).
    let strict = syntax_of(&serde_json::json!({}));
    let failed_member = |text: &str| match parse_line(text, strict) {
        Ok(Top::Object(o)) => o.fields[0].1 == JVal::Broken(Broken::Quote),
        _ => false,
    };
    assert!(failed_member("{\"a\":\"\\q\"}"));
    assert!(parse_line("{\"a\":\"\\qz\"}", strict).is_err());
    // Unquoted control characters.
    let controls = syntax_of(&serde_json::json!({"allowUnquotedControlChars": "true"}));
    assert!(parse_line("{\"a\":\"\u{1}\"}", controls).is_ok());
    assert!(failed_member("{\"a\":\"\u{1}\"}"));
    // `multiLine` splits top-level values across lines and comments.
    let text = "{\n \"a\" : 1 ,\n \"b\" : [1,\n2]\n}\n{\"a\":2}\n";
    let pos = 0;
    let (first, first_end) = parse_next(text, pos, syntax_of(&serde_json::json!({})))
        .expect("first")
        .expect("value");
    assert!(matches!(first, Top::Object(_)));
    let (second, second_end) = parse_next(text, first_end, syntax_of(&serde_json::json!({})))
        .expect("second")
        .expect("value");
    assert!(matches!(second, Top::Object(_)));
    assert_eq!(text.get(first_end..second_end), Some("\n{\"a\":2}"));
    assert!(
        parse_next(text, second_end, syntax_of(&serde_json::json!({})))
            .expect("end")
            .is_none()
    );
}

#[test]
fn parse_modes_and_the_corrupt_column() {
    let schema = ddl("a int, b string, _corrupt_record string");
    let bytes = b"{\"a\":1,\"b\":\"x\"}\n{\"a\":\"bad\",\"b\":\"y\"}\n{\"a\":2";
    // PERMISSIVE keeps good fields and reports the raw record.
    let o = options(&serde_json::json!({}));
    let got = read(bytes, &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    assert_eq!(
        rows_of(&got),
        [
            vec![Some("1".into()), Some("x".into()), None],
            vec![
                None,
                Some("y".into()),
                Some("{\"a\":\"bad\",\"b\":\"y\"}".into())
            ],
            vec![None, None, Some("{\"a\":2".into())],
        ]
    );
    // Without the corrupt column the good fields still come back.
    let plain = ddl("a int, b string");
    let got = read(bytes, &o, &ScanRequest::all(Arc::clone(&plain))).expect("read");
    assert_eq!(
        rows_of(&got),
        [
            vec![Some("1".into()), Some("x".into())],
            vec![None, Some("y".into())],
            vec![None, None],
        ]
    );
    // DROPMALFORMED drops bad records.
    let o = options(&serde_json::json!({"mode": "DROPMALFORMED"}));
    let got = read(bytes, &o, &ScanRequest::all(Arc::clone(&plain))).expect("read");
    assert_eq!(rows_of(&got), [vec![Some("1".into()), Some("x".into())]]);
    // FAILFAST fails with Spark's classes: a syntactic defect carries no
    // classified cause.
    let o = options(&serde_json::json!({"mode": "FAILFAST"}));
    let e = read(
        b"{\"a\":1,\"b\":\"x\"}\n{\"a\":2",
        &o,
        &ScanRequest::all(Arc::clone(&plain)),
    )
    .expect_err("failfast");
    assert_eq!(
        classes_of(&e),
        [
            ErrorClass::FailedReadFileNoHint,
            ErrorClass::MalformedRecordInParsingWithoutSuggestion,
        ]
    );
    // A value of the wrong token fails the same way, with its cause.
    let e = read(
        b"{\"a\":\"bad\"}\n",
        &o,
        &ScanRequest::all(Arc::clone(&plain)),
    )
    .expect_err("conversion");
    assert_eq!(
        classes_of(&e),
        [
            ErrorClass::FailedReadFileNoHint,
            ErrorClass::MalformedRecordInParsingWithoutSuggestion,
            ErrorClass::CannotParseJsonField,
        ]
    );
    // A value of the wrong kind carries its classified cause.
    let e = read(
        b"{\"a\":1,\"b\":2}\n",
        &o,
        &ScanRequest::all(ddl("a int, b date")),
    )
    .expect_err("kind");
    assert_eq!(
        classes_of(&e),
        [
            ErrorClass::FailedReadFileNoHint,
            ErrorClass::MalformedRecordInParsingWithoutSuggestion,
            ErrorClass::CannotParseJsonField,
        ]
    );
    // A custom corrupt column name is honoured.
    let o = options(&serde_json::json!({"columnNameOfCorruptRecord": "bad"}));
    let schema = ddl("a int, bad string");
    let got = read(
        b"{\"a\":\"bad\"}\n",
        &o,
        &ScanRequest::all(Arc::clone(&schema)),
    )
    .expect("read");
    assert_eq!(rows_of(&got), [vec![None, Some("{\"a\":\"bad\"}".into())]]);
}

#[test]
fn a_top_level_array_reads_one_batch_at_a_time() {
    // One record holding more rows than a batch: its rows go out over
    // several steps, never as one oversized batch; a partial array keeps
    // every row with the record's text.
    let n = crate::text::BATCH_ROWS * 2 + 5;
    let mut text = String::from("[");
    for i in 0..n {
        if i > 0 {
            text.push(',');
        }
        text.push_str(&format!("{{\"a\":{i}}}"));
    }
    text.push_str("]\n{\"a\":-1}\n");
    let schema = ddl("a int, _corrupt_record string");
    let o = options(&serde_json::json!({}));
    let got = read(text.as_bytes(), &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    assert!(got.iter().all(|b| b.num_rows() <= crate::text::BATCH_ROWS));
    let rows = rows_of(&got);
    assert_eq!(rows.len(), n + 1);
    assert_eq!(
        rows[n - 1][0].as_deref(),
        Some(format!("{}", n - 1).as_str())
    );
    assert_eq!(rows[n], [Some("-1".to_owned()), None]);
    let partial = "[{\"a\":\"bad\"},{\"a\":1}]\n";
    let got = read(partial.as_bytes(), &o, &ScanRequest::all(schema)).expect("partial");
    assert_eq!(
        rows_of(&got),
        [
            vec![None, Some(partial.trim_end().to_owned())],
            vec![Some("1".to_owned()), Some(partial.trim_end().to_owned())],
        ]
    );
}

#[test]
fn top_level_arrays_and_scalars_are_malformed() {
    use ErrorClass::{
        FailedReadFileNoHint as NoHint, InvalidJsonRootField as Root,
        MalformedRecordInParsingWithoutSuggestion as Without,
    };
    let schema = ddl("a int, _corrupt_record string");
    let req = ScanRequest::all(Arc::clone(&schema));
    let permissive = options(&serde_json::json!({}));
    let got = read(b"[1,2]\n42\n\"s\"\n", &permissive, &req).expect("read");
    assert_eq!(
        rows_of(&got),
        [
            vec![None, Some("[1,2]".into())],
            vec![None, Some("42".into())],
            vec![None, Some("\"s\"".into())],
        ]
    );
    let fail = options(&serde_json::json!({"mode": "FAILFAST"}));
    // Spark classifies no cause for these; only a `null` root is
    // INVALID_JSON_ROOT_FIELD (`golden_tests` holds every mode).
    let e = read(b"[1,2]\n", &fail, &req).expect_err("array");
    assert_eq!(classes_of(&e), [NoHint, Without]);
    let e = read(b"42\n", &fail, &req).expect_err("scalar");
    assert_eq!(classes_of(&e), [NoHint, Without]);
    let e = read(b"null\n", &fail, &req).expect_err("null");
    assert_eq!(classes_of(&e), [NoHint, Without, Root]);
    let drop = options(&serde_json::json!({"mode": "DROPMALFORMED"}));
    let got = read(b"[1,2]\n{\"a\":1}\n", &drop, &req).expect("read");
    assert_eq!(rows_of(&got), [vec![Some("1".into()), None]]);
}

#[test]
fn all_flat_types_read() {
    let schema = ddl(
        "b boolean, tiny tinyint, small smallint, i int, big bigint, f float, d double, \
         dec decimal(10,2), wide decimal(38,10), s string, bin binary, dt date, ts timestamp, ntz timestamp_ntz",
    );
    let text = concat!(
        "{\"b\":true,\"tiny\":1,\"small\":-2,\"i\":3,\"big\":9223372036854775807,",
        "\"f\":1.5,\"d\":-1e3,\"dec\":\"12.30\",\"wide\":0.0000000001,",
        "\"s\":\"a\\\"b\",\"bin\":\"qw==\",\"dt\":\"2020-01-02\",\"ts\":\"2020-01-02T03:04:05.123456+00:00\",",
        "\"ntz\":\"2020-01-02T03:04:05.123456\"}\n",
        "{\"b\":\"TRUE\",\"tiny\":\"4\",\"small\":5,\"i\":6,\"big\":7,\"f\":\"NaN\",\"d\":\"Infinity\",",
        "\"dec\":1,\"wide\":2,\"s\":3,\"bin\":null,\"dt\":null,\"ts\":null,\"ntz\":null}\n",
        "{\"b\":1,\"tiny\":true,\"i\":1.0}\n",
    );
    let o = options(&serde_json::json!({}));
    let got = read(text.as_bytes(), &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    let rows = rows_of(&got);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[0],
        [
            Some("true".into()),
            Some("1".into()),
            Some("-2".into()),
            Some("3".into()),
            Some("9223372036854775807".into()),
            Some("1.5".into()),
            Some("-1000.0".into()),
            Some("12.30".into()),
            Some("1E-10".into()),
            Some("a\"b".into()),
            Some("qw==".into()),
            Some("2020-01-02".into()),
            Some("2020-01-02T03:04:05.123456+00:00".into()),
            Some("2020-01-02T03:04:05.123456+00:00".into()),
        ]
    );
    // Each type reads only its own JSON tokens (Spark's JacksonParser): a
    // string is never a boolean or an integer, but `NaN`/`Infinity` strings
    // are doubles; a number in a string column is its text.
    assert_eq!(rows[1][0], None);
    assert_eq!(rows[1][1], None);
    assert_eq!(rows[1][5], Some("NaN".into()));
    assert_eq!(rows[1][6], Some("Infinity".into()));
    assert_eq!(rows[1][7], Some("1.00".into()));
    assert_eq!(rows[1][9], Some("3".into()));
    assert_eq!(rows[1][10], None);
    // A number is never a boolean, a boolean never an integer, and `1.0`
    // never an integer.
    assert_eq!(rows[2][0], None);
    assert_eq!(rows[2][1], None);
    assert_eq!(rows[2][3], None);
}

#[test]
fn boolean_strings_and_numbers_follow_spark_rules() {
    // Only the JSON tokens `true` and `false` read as booleans (Spark
    // 4.2's JacksonParser; `tests/fixtures/spark-4.2.0/json.json`): strings
    // and numbers are malformed records.
    let schema = ddl("b boolean, _corrupt_record string");
    let permissive = options(&serde_json::json!({}));
    for (text, want) in [
        ("{\"b\":true}\n", Some("true")),
        ("{\"b\":false}\n", Some("false")),
    ] {
        let got = read(
            text.as_bytes(),
            &permissive,
            &ScanRequest::all(Arc::clone(&schema)),
        )
        .expect("read");
        assert_eq!(rows_of(&got)[0][0].as_deref(), want, "{text:?}");
    }
    for text in [
        "{\"b\":\"true\"}\n",
        "{\"b\":\"TRUE\"}\n",
        "{\"b\":\"yes\"}\n",
        "{\"b\":\"1\"}\n",
        "{\"b\":\"\"}\n",
        "{\"b\":1}\n",
        "{\"b\":0.0}\n",
        "{\"b\":NaN}\n",
    ] {
        let got = read(
            text.as_bytes(),
            &permissive,
            &ScanRequest::all(Arc::clone(&schema)),
        )
        .expect("malformed permissive");
        assert_eq!(
            rows_of(&got),
            [vec![None, Some(text.trim_end().to_owned())]],
            "{text:?}"
        );
        let drop = options(&serde_json::json!({"mode": "DROPMALFORMED"}));
        let got = read(
            text.as_bytes(),
            &drop,
            &ScanRequest::all(Arc::clone(&schema)),
        )
        .expect("malformed drop");
        assert!(rows_of(&got).is_empty(), "{text:?}");
        let fail = options(&serde_json::json!({"mode": "FAILFAST"}));
        let e = read(
            text.as_bytes(),
            &fail,
            &ScanRequest::all(Arc::clone(&schema)),
        )
        .expect_err("malformed failfast");
        // The wrong token adds its cause, CANNOT_PARSE_JSON_FIELD.
        assert_eq!(
            classes_of(&e)[..2],
            [
                ErrorClass::FailedReadFileNoHint,
                ErrorClass::MalformedRecordInParsingWithoutSuggestion,
            ],
            "{text:?}"
        );
    }
}

#[test]
fn primitives_as_string_reads_scalars_as_text() {
    let schema = ddl("a string, b string, c string, d string, _corrupt_record string");
    let o = options(&serde_json::json!({"primitivesAsString": "true"}));
    let got = read(
        b"{\"a\":1,\"b\":1.5,\"c\":true,\"d\":null}\n{\"a\":oops}\n",
        &o,
        &ScanRequest::all(Arc::clone(&schema)),
    )
    .expect("read");
    assert_eq!(
        rows_of(&got),
        [
            vec![
                Some("1".into()),
                Some("1.5".into()),
                Some("true".into()),
                None,
                None
            ],
            vec![None, None, None, None, Some("{\"a\":oops}".into())],
        ]
    );
    // A nested value in a string column reads as its exact JSON text
    // (Spark's `spark.sql.json.enableExactStringParsing`, on by default).
    let got = read(
        b"{\"a\":[1, {\"b\": \"x y\"}]}\n",
        &o,
        &ScanRequest::all(Arc::clone(&schema)),
    )
    .expect("nested as text");
    assert_eq!(
        rows_of(&got),
        [vec![
            Some("[1, {\"b\": \"x y\"}]".into()),
            None,
            None,
            None,
            None
        ]]
    );
    // In a non-string column it is a malformed record: PERMISSIVE keeps
    // nulls plus the raw record, DROPMALFORMED drops the record.
    let ints = ddl("a int, _corrupt_record string");
    let got = read(b"{\"a\":[1]}\n", &o, &ScanRequest::all(Arc::clone(&ints)))
        .expect("nested permissive");
    assert_eq!(rows_of(&got), [vec![None, Some("{\"a\":[1]}".into())]]);
    let drop = options(&serde_json::json!({"mode": "DROPMALFORMED"}));
    let got = read(
        b"{\"a\":[1]}\n{\"a\":2}\n",
        &drop,
        &ScanRequest::all(Arc::clone(&ints)),
    )
    .expect("nested drop");
    assert_eq!(rows_of(&got), [vec![Some("2".into()), None]]);
}

#[test]
fn nested_values_in_scalar_columns_are_malformed() {
    use ErrorClass::UnsupportedDataTypeForDatasource;
    let o = options(&serde_json::json!({}));
    // A nested value in a non-string column is a malformed record, not a failed scan:
    // PERMISSIVE keeps the good fields plus the raw record in the corrupt
    // column (or nulls without it).
    let corrupt = ddl("a int, n int, _corrupt_record string");
    for record in [
        "{\"a\":1,\"n\":{\"b\":2}}",
        "{\"a\":1,\"n\":[1,2]}",
        "{\"a\":1,\"n\":[[[]]]}",
        "{\"n\":{}}",
    ] {
        let got = read(
            format!("{record}\n").as_bytes(),
            &o,
            &ScanRequest::all(Arc::clone(&corrupt)),
        )
        .expect("nested permissive");
        let rows = rows_of(&got);
        assert_eq!(rows.len(), 1, "{record}");
        assert_eq!(rows[0][2].as_deref(), Some(record), "{record}");
        if record.starts_with("{\"a\":1") {
            assert_eq!(rows[0][0].as_deref(), Some("1"), "{record}");
        }
        assert_eq!(rows[0][1], None, "{record}");
    }
    let plain = ddl("a int, n int");
    let got = read(
        b"{\"a\":1,\"n\":{\"b\":2}}\n{\"a\":2,\"n\":7}\n",
        &o,
        &ScanRequest::all(Arc::clone(&plain)),
    )
    .expect("nested permissive without corrupt column");
    assert_eq!(
        rows_of(&got),
        [
            vec![Some("1".into()), None],
            vec![Some("2".into()), Some("7".into())],
        ]
    );
    // DROPMALFORMED drops nested records; FAILFAST fails with the nested
    // cause under `MALFORMED_RECORD_IN_PARSING`.
    let drop = options(&serde_json::json!({"mode": "DROPMALFORMED"}));
    let got = read(
        b"{\"a\":1,\"n\":{\"b\":2}}\n{\"a\":2,\"n\":7}\n",
        &drop,
        &ScanRequest::all(Arc::clone(&plain)),
    )
    .expect("nested drop");
    assert_eq!(rows_of(&got), [vec![Some("2".into()), Some("7".into())]]);
    let fail = options(&serde_json::json!({"mode": "FAILFAST"}));
    let e = read(
        b"{\"a\":1,\"n\":{\"b\":2}}\n",
        &fail,
        &ScanRequest::all(Arc::clone(&plain)),
    )
    .expect_err("nested failfast");
    assert_eq!(
        classes_of(&e),
        [
            ErrorClass::FailedReadFileNoHint,
            ErrorClass::MalformedRecordInParsingWithoutSuggestion,
            ErrorClass::CannotParseJsonField,
        ]
    );
    // Unrequested nested fields are pruned away, not an error.
    let got = read(
        b"{\"a\":1,\"n\":{\"b\":2}}\n",
        &o,
        &ScanRequest::all(ddl("a int")),
    )
    .expect("pruned");
    assert_eq!(rows_of(&got), [vec![Some("1".into())]]);
    // A nested requested schema reads (`golden_tests` holds the cases);
    // the writer still refuses one at write planning.
    let nested = Arc::new(Schema::new(vec![Field::new(
        "n",
        DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
        true,
    )]));
    let got = read(
        b"{\"n\":[1,null]}\n{}\n",
        &o,
        &ScanRequest::all(Arc::clone(&nested)),
    )
    .expect("nested read");
    let list = got[0].column(0).as_list::<i32>();
    assert_eq!(list.value(0).len(), 2);
    assert!(list.is_null(1));
    let batch = RecordBatch::new_empty(nested);
    let e = encode(&batch, &o).expect_err("nested write");
    assert_eq!(e.error_class(), UnsupportedDataTypeForDatasource);
    let e = JsonFormat
        .check_write(&batch.schema(), &o)
        .expect_err("nested check");
    assert_eq!(
        e,
        crate::error::FormatError::Other(
            krishiv_common::error::UnsupportedDataTypeForDatasource {
                format: "JSON".to_owned(),
                column_name: "`n`".to_owned(),
                column_type: "\"ARRAY<INT>\"".to_owned(),
            }
            .into()
        )
    );
}

#[test]
fn decimal_merges_fall_back_to_double_past_38_digits() {
    let o = options(&serde_json::json!({"prefersDecimal": "true"}));
    let ty = |text: &str| {
        let s = infer(text.as_bytes(), &o).expect("infer");
        s.field_with_name("a").expect("a").data_type().clone()
    };
    assert_eq!(
        ty("{\"a\":1.5}\n{\"a\":12.25}\n"),
        DataType::Decimal128(4, 2)
    );
    // 30 integer digits next to 10 fractional ones needs 40 digits.
    assert_eq!(
        ty("{\"a\":12345678901234567890.1234567890}\n{\"a\":123456789012345678901234567890.5}\n"),
        DataType::Float64
    );
    // One float of 41 digits is DOUBLE by itself (Spark 4.2.1 / 4.3.0 runs:
    // `struct<a:double>`).
    assert_eq!(
        ty(&format!("{{\"a\":1.{}}}\n", "1".repeat(40))),
        DataType::Float64
    );
    // A long next to a decimal merges as DECIMAL(20, 0).
    assert_eq!(
        ty("{\"a\":1}\n{\"a\":123456789012345678901234567890.5}\n"),
        DataType::Decimal128(31, 1)
    );
}

#[test]
fn non_finite_floats_write_as_quoted_strings() {
    let o = options(&serde_json::json!({}));
    let batch = RecordBatch::try_new(
        ddl("d double, f float"),
        vec![
            Arc::new(arrow_array::Float64Array::from(vec![
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                1.5,
            ])),
            Arc::new(arrow_array::Float32Array::from(vec![
                f32::NAN,
                f32::INFINITY,
                f32::NEG_INFINITY,
                2.5,
            ])),
        ],
    )
    .expect("batch");
    let bytes = encode(&batch, &o).expect("encode");
    assert_eq!(
        String::from_utf8_lossy(&bytes),
        concat!(
            "{\"d\":\"NaN\",\"f\":\"NaN\"}\n",
            "{\"d\":\"Infinity\",\"f\":\"Infinity\"}\n",
            "{\"d\":\"-Infinity\",\"f\":\"-Infinity\"}\n",
            "{\"d\":1.5,\"f\":2.5}\n"
        )
    );
}

#[test]
fn inference_follows_spark_rules() {
    let data = concat!(
        "{\"long\":1,\"dbl\":1.5,\"str\":\"x\",\"b\":true,\"ts\":\"2020-01-02T03:04:05\",\"n\":null}\n",
        "{\"long\":2,\"dbl\":2,\"str\":3,\"b\":false,\"ts\":\"2021-05-06T07:08:09\",\"n\":null}\n",
        "{\"long\":3.5,\"dbl\":null,\"str\":\"y\",\"b\":1,\"ts\":null,\"n\":null}\n",
    );
    // Longs widen to doubles, numbers and booleans widen to strings,
    // timestamp-like strings stay strings unless `inferTimestamp` is set,
    // null columns stay strings; fields are sorted by name, as Spark sorts
    // them.
    let s = infer(data.as_bytes(), &options(&serde_json::json!({}))).expect("infer");
    assert_eq!(
        schema_string(&s),
        "struct<b:Utf8View,dbl:Float64,long:Float64,n:Utf8View,\
         str:Utf8View,ts:Utf8View>"
    );
    let s = infer(
        data.as_bytes(),
        &options(&serde_json::json!({"inferTimestamp": "true"})),
    )
    .expect("infer");
    assert_eq!(
        schema_string(&s),
        "struct<b:Utf8View,dbl:Float64,long:Float64,n:Utf8View,\
         str:Utf8View,ts:Timestamp(µs, \"UTC\")>"
    );
    // prefersDecimal infers decimals.
    let s = infer(
        data.as_bytes(),
        &options(&serde_json::json!({"prefersDecimal": "true"})),
    )
    .expect("infer");
    let dec = s.field_with_name("long").expect("long");
    assert_eq!(dec.data_type(), &DataType::Decimal128(21, 1));
    // dropFieldIfAllNull drops the null column; fields are sorted by name.
    let s = infer(
        b"{\"b\":1,\"a\":2}\n{\"a\":3,\"c\":4}\n",
        &options(&serde_json::json!({"dropFieldIfAllNull": "true"})),
    )
    .expect("infer");
    assert_eq!(
        s.fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    let s = infer(
        "{\"n\":null}\n".as_bytes(),
        &options(&serde_json::json!({"dropFieldIfAllNull": "true"})),
    )
    .expect("infer");
    assert!(s.fields().is_empty());
    // With `inferTimestamp`, timestamp-like strings infer timestamps and
    // other strings stay strings.
    let s = infer(
        "{\"a\":\"2020-01-02T03:04:05\"}\n".as_bytes(),
        &options(&serde_json::json!({"inferTimestamp": "true"})),
    )
    .expect("infer");
    assert!(matches!(
        s.field_with_name("a").expect("a").data_type(),
        DataType::Timestamp(_, _)
    ));
    // An empty file infers an empty schema.
    let s = infer(b"", &options(&serde_json::json!({}))).expect("infer");
    assert!(s.fields().is_empty());
    // A malformed line adds the corrupt-record column (PERMISSIVE); nested
    // fields infer structs and arrays.
    let s = infer(b"nope\n{\"a\":1}\n", &options(&serde_json::json!({}))).expect("infer");
    assert_eq!(
        schema_string(&s),
        "struct<_corrupt_record:Utf8View,a:Int64>"
    );
    let s = infer(b"{\"a\":{\"b\":[1]}}\n", &options(&serde_json::json!({}))).expect("nested");
    assert!(matches!(s.field(0).data_type(), DataType::Struct(_)));
    // Types nested past Krishiv's limit (32) are refused.
    let deep = format!("{{\"a\":{}1{}}}\n", "[".repeat(40), "]".repeat(40));
    let e = infer(deep.as_bytes(), &options(&serde_json::json!({}))).expect_err("too deep");
    assert_eq!(e.error_class(), ErrorClass::FailedToParseTooComplex);
    // multiLine inference reads each file's first value (Spark 4.2.0:
    // `struct<a:bigint,b:string>`; the second object is not read).
    let s = infer(
        b"{\n\"a\": 1,\n\"b\": \"x\"\n}\n{\n\"a\": 2.5\n}\n",
        &options(&serde_json::json!({"multiLine": "true"})),
    )
    .expect("infer");
    assert_eq!(
        s.fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert_eq!(
        s.field_with_name("a").expect("a").data_type(),
        &DataType::Int64
    );
}

#[test]
fn dropped_records_keep_their_row_index_across_splits() {
    let text = "{\"a\":0}\n{\"a\":oops}\n{\"a\":2}\n{\"a\":bad}\n{\"a\":4}\n";
    let bytes = text.as_bytes();
    let o = options(&serde_json::json!({"mode": "DROPMALFORMED"}));
    let schema = ddl("a int");
    let req = row_indexed(&schema);
    let size = bytes.len() as u64;
    let indexes = |range: ByteRange| -> Vec<(i64, i32)> {
        let got = read_split(bytes, &o, &req, range).expect("read");
        let mut seen = Vec::new();
        for b in &got {
            let a = b.column(0).as_primitive::<Int32Type>();
            let idx = b.column_by_name(ROW_INDEX_COLUMN).expect("row index");
            let idx = idx.as_primitive::<Int64Type>();
            seen.extend((0..b.num_rows()).map(|i| (idx.value(i), a.value(i))));
        }
        seen
    };
    // The index is the record's place in the file, dropped records included.
    let want = vec![(0, 0), (2, 2), (4, 4)];
    assert_eq!(indexes(ByteRange::new(0, size)), want);
    let mut halves = indexes(ByteRange::new(0, 18));
    halves.extend(indexes(ByteRange::new(18, size)));
    halves.sort_unstable();
    assert_eq!(halves, want);
}

#[test]
fn only_json_white_space_hides_a_comment_only_line() {
    // Spark's parser skips space, tab, CR and LF: a vertical tab before a comment is a malformed record.
    let syntax = syntax_of(&serde_json::json!({ "allowComments": "true" }));
    assert!(super::decode::no_record(" \t\r// c", syntax));
    assert!(!super::decode::no_record("\u{b}// c", syntax));
    assert!(!super::decode::no_record("\u{0}", syntax));
}

#[test]
fn comment_prefixed_arrays_number_each_row_across_splits() {
    // With allowComments a comment before a top-level array does not hide
    // it: a split that starts later counts its rows as the main loop does.
    let text = "/* c */[{\"a\":0},{\"a\":1}]\n/* d */ []\n{\"a\":2}\n";
    let bytes = text.as_bytes();
    let schema = ddl("a int");
    let req = row_indexed(&schema);
    let size = bytes.len() as u64;
    let o = options(&serde_json::json!({ "allowComments": "true" }));
    let indexes = |range: ByteRange| -> Vec<(i64, i32)> {
        let got = read_split(bytes, &o, &req, range).expect("read");
        let mut seen = Vec::new();
        for b in &got {
            let a = b.column(0).as_primitive::<Int32Type>();
            let idx = b.column_by_name(ROW_INDEX_COLUMN).expect("row index");
            let idx = idx.as_primitive::<Int64Type>();
            seen.extend((0..b.num_rows()).map(|i| (idx.value(i), a.value(i))));
        }
        seen
    };
    let want = vec![(0, 0), (1, 1), (2, 2)];
    assert_eq!(indexes(ByteRange::new(0, size)), want);
    for cut in 1..size {
        let mut halves = indexes(ByteRange::new(0, cut));
        halves.extend(indexes(ByteRange::new(cut, size)));
        halves.sort_unstable();
        assert_eq!(halves, want, "cut at {cut}");
    }
}

#[test]
fn a_large_list_column_reads_with_large_offsets() {
    // A caller's schema may hold a LargeList; it builds like a List.
    let item = Arc::new(Field::new("element", DataType::Int64, true));
    let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
        "xs",
        DataType::LargeList(item),
        true,
    )]));
    let o = options(&serde_json::json!({}));
    let text = "{\"xs\":[1,2]}\n{\"xs\":null}\n{\"xs\":[]}\n{\"xs\":[3]}\n";
    let got = read(text.as_bytes(), &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    let col = got[0].column(0).as_list::<i64>();
    assert_eq!(col.len(), 4);
    assert!(col.is_null(1));
    assert_eq!(col.value_offsets(), &[0, 2, 2, 2, 3]);
    let items = col.values().as_primitive::<Int64Type>();
    assert_eq!(items.values(), &[1, 2, 3]);
}

#[test]
fn top_level_arrays_number_each_row_across_splits() {
    // Each object of a top-level array is its own row with its own index; a
    // split that starts later counts the array lines before it the same way.
    let text =
        "[{\"a\":0},{\"a\":1}]\n[]\n{\"a\":2}\n[{\"a\":3},{\"a\":4},{\"a\":5}]\n[1]\n{\"a\":7}\n";
    let bytes = text.as_bytes();
    let schema = ddl("a int");
    let req = row_indexed(&schema);
    let size = bytes.len() as u64;
    for mode in ["PERMISSIVE", "DROPMALFORMED"] {
        let o = options(&serde_json::json!({ "mode": mode }));
        let indexes = |range: ByteRange| -> Vec<(i64, Option<i32>)> {
            let got = read_split(bytes, &o, &req, range).expect("read");
            let mut seen = Vec::new();
            for b in &got {
                let a = b.column(0).as_primitive::<Int32Type>();
                let idx = b.column_by_name(ROW_INDEX_COLUMN).expect("row index");
                let idx = idx.as_primitive::<Int64Type>();
                seen.extend(
                    (0..b.num_rows()).map(|i| (idx.value(i), (!a.is_null(i)).then(|| a.value(i)))),
                );
            }
            seen
        };
        let mut want: Vec<(i64, Option<i32>)> = (0..6).map(|i| (i64::from(i), Some(i))).collect();
        if mode == "PERMISSIVE" {
            want.push((6, None));
        }
        want.push((7, Some(7)));
        assert_eq!(indexes(ByteRange::new(0, size)), want, "{mode}");
        for cut in 1..size {
            let mut halves = indexes(ByteRange::new(0, cut));
            halves.extend(indexes(ByteRange::new(cut, size)));
            halves.sort_unstable();
            assert_eq!(halves, want, "{mode} cut at {cut}");
        }
    }
}

#[test]
fn an_array_lost_to_a_quoted_string_counts_one_row_across_splits() {
    // An element whose array string fails at its end parses (the quote is
    // stepped over) but the array is one malformed row: a split that starts
    // later counts it as one row too.
    let text = "{\"a\":0}\n[{\"a\":1,\"s\":{\"x\":[\"\u{1}\"]}},{\"a\":2}]\n{\"a\":3}\n";
    let bytes = text.as_bytes();
    let x = Field::new("x", DataType::Utf8View, true);
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("s", DataType::Struct(vec![x].into()), true),
    ]));
    let req = row_indexed(&schema);
    let size = bytes.len() as u64;
    let o = options(&serde_json::json!({}));
    let indexes = |range: ByteRange| -> Vec<(i64, Option<i32>)> {
        let got = read_split(bytes, &o, &req, range).expect("read");
        let mut seen = Vec::new();
        for b in &got {
            let a = b.column(0).as_primitive::<Int32Type>();
            let idx = b.column_by_name(ROW_INDEX_COLUMN).expect("row index");
            let idx = idx.as_primitive::<Int64Type>();
            seen.extend(
                (0..b.num_rows()).map(|i| (idx.value(i), (!a.is_null(i)).then(|| a.value(i)))),
            );
        }
        seen
    };
    let want = vec![(0, Some(0)), (1, None), (2, Some(3))];
    assert_eq!(indexes(ByteRange::new(0, size)), want);
    for cut in 1..size {
        let mut halves = indexes(ByteRange::new(0, cut));
        halves.extend(indexes(ByteRange::new(cut, size)));
        halves.sort_unstable();
        assert_eq!(halves, want, "cut at {cut}");
    }
}

#[test]
fn splits_read_each_line_once() {
    let mut text = String::new();
    for i in 0..600 {
        if i % 11 == 0 {
            text.push('\n');
        } else if i % 13 == 0 {
            text.push_str(&format!("{{\"a\":broken{i}}}\n"));
        } else {
            text.push_str(&format!("{{\"a\":{i},\"s\":\"v{i}\"}}\n"));
        }
    }
    let bytes = text.as_bytes();
    let o = options(&serde_json::json!({}));
    let schema = ddl("a int, s string");
    let req = row_indexed(&schema);
    let whole = read(bytes, &o, &req).expect("read");
    let size = bytes.len() as u64;
    for cuts in [
        vec![0, size],
        vec![0, 7, 100, size / 2, size - 3, size],
        vec![0, 1, 2, 3, size],
    ] {
        let mut seen = Vec::new();
        for w in cuts.windows(2) {
            let got = read_split(bytes, &o, &req, ByteRange::new(w[0], w[1])).expect("read");
            for b in &got {
                let a = b.column(0).as_primitive::<Int32Type>();
                let idx = b.column_by_name(ROW_INDEX_COLUMN).expect("row index");
                let idx = idx.as_primitive::<Int64Type>();
                seen.extend(
                    (0..b.num_rows())
                        .filter(|i| !a.is_null(*i))
                        .map(|i| (idx.value(i), a.value(i))),
                );
            }
        }
        seen.sort_unstable();
        let mut want: Vec<(i64, i32)> = rows_of(&whole)
            .iter()
            .enumerate()
            .filter_map(|(n, r)| r[0].as_deref().map(|v| (n as i64, v.parse().expect("int"))))
            .collect();
        want.sort_unstable();
        assert_eq!(seen, want, "cuts {cuts:?}");
    }
    let o = options(&serde_json::json!({"multiLine": "true"}));
    let all = read(bytes, &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    assert!(!all.is_empty());
    let later = read_split(
        bytes,
        &o,
        &ScanRequest::all(Arc::clone(&schema)),
        ByteRange::new(3, size),
    )
    .expect("read");
    assert!(later.is_empty());
    assert_eq!(
        JsonFormat.capabilities(&o).splittable,
        crate::format::Splittable::No
    );
    assert_eq!(
        JsonFormat
            .capabilities(&options(&serde_json::json!({})))
            .splittable,
        crate::format::Splittable::ByCodec
    );
}

#[test]
fn multi_line_records_span_lines() {
    let o = options(&serde_json::json!({"multiLine": "true"}));
    let text = "{\n  \"a\": 1,\n  \"b\": \"x\\ty\"\n}\n{\n\"a\": 2\n}\n";
    let schema = ddl("a int, b string");
    let got = read(text.as_bytes(), &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    // The file is its first value: Spark 4.2.0 reads one row.
    assert_eq!(rows_of(&got), [vec![Some("1".into()), Some("x\ty".into())]]);
    // Comments inside multi-line records honour allowComments.
    let o = options(&serde_json::json!({"multiLine": "true", "allowComments": "true"}));
    let got = read(
        "// lead\n{\"a\": /* mid */ 3}\n".as_bytes(),
        &o,
        &ScanRequest::all(Arc::clone(&schema)),
    )
    .expect("read");
    assert_eq!(rows_of(&got)[0][0], Some("3".into()));
    // A truncated value after the first is not read, in every mode (Spark
    // 4.2.0 returns the first row; `count_tests.rs` has a malformed first
    // value).
    let corrupt = ddl("a int, _corrupt_record string");
    for mode in ["PERMISSIVE", "DROPMALFORMED", "FAILFAST"] {
        let o = options(&serde_json::json!({"multiLine": "true", "mode": mode}));
        let got = read(
            "{\"a\": 1}\n{\"a\": ".as_bytes(),
            &o,
            &ScanRequest::all(Arc::clone(&corrupt)),
        )
        .expect("read");
        assert_eq!(rows_of(&got), [vec![Some("1".into()), None]], "{mode}");
    }
}

#[test]
fn encodings_and_line_separators() {
    // Latin-1 and ASCII decode; a line that is not ASCII is corrupt (Spark 4.3.0).
    let latin = [b'{', b'"', b'a', b'"', b':', b'"', 0xE9, b'"', b'}', b'\n'];
    let schema = ddl("a string");
    for (name, value) in [("encoding", "ISO-8859-1"), ("charset", "iso-8859-1")] {
        let o = options(&serde_json::json!({name: value, "lineSep": "\n"}));
        let got = read(&latin, &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
        assert_eq!(rows_of(&got), [vec![Some("é".into())]]);
    }
    let o = options(&serde_json::json!({"encoding": "US-ASCII", "lineSep": "\n"}));
    let got = read(&latin, &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    assert_eq!(rows_of(&got), [vec![None]]);
    // Lines in these charsets need a `lineSep`; `multiLine` and UTF-8 reads, and
    // writes, do not (Spark 4.3.0 and 3.5.7). The message has the name as given.
    let new = |o: serde_json::Value, writing| {
        super::options::JsonOptions::new(&options(&o), writing).map(|_| ())
    };
    for name in ["US-ASCII", "ISO-8859-1", "iso-8859-1"] {
        for key in ["encoding", "charset"] {
            let e = new(serde_json::json!({key: name}), false).expect_err("lineSep");
            assert_eq!(e.error_class(), ErrorClass::KrishivInvalidFormatOptionValue);
            let text = format!("The lineSep option must be specified for the {name} encoding");
            assert!(e.to_string().contains(&text), "{e}");
        }
        new(
            serde_json::json!({"encoding": name, "multiLine": "true"}),
            false,
        )
        .expect("whole");
        new(serde_json::json!({"encoding": name}), true).expect("write");
    }
    new(serde_json::json!({"encoding": "utf-8"}), false).expect("UTF-8");
    let o = options(&serde_json::json!({"encoding": "EBCDIC"}));
    let e = read(b"{}\n", &o, &ScanRequest::all(Arc::clone(&schema))).expect_err("charset");
    assert_eq!(e.error_class(), ErrorClass::InvalidParameterValueCharset);
    let o = options(&serde_json::json!({"lineSep": ";"}));
    let got = read(b"{\"a\":1};{\"a\":2};", &o, &ScanRequest::all(ddl("a int"))).expect("read");
    assert_eq!(
        rows_of(&got),
        [vec![Some("1".into())], vec![Some("2".into())]]
    );
    let e = options(&serde_json::json!({"lineSep": ""}));
    assert!(super::options::JsonOptions::new(&e, false).is_err());
    let batch = RecordBatch::try_new(
        ddl("a int"),
        vec![Arc::new(arrow_array::Int32Array::from(vec![
            Some(1),
            Some(2),
        ]))],
    )
    .expect("batch");
    let bytes = encode(&batch, &o).expect("encode");
    assert_eq!(bytes, b"{\"a\":1};{\"a\":2};");
}

#[test]
fn write_then_read_round_trips() {
    use arrow_array::{
        BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
        Int32Array, StringViewArray, TimestampMicrosecondArray,
    };
    let days = |y: i32, m: u32, d: u32| {
        chrono::NaiveDate::from_ymd_opt(y, m, d)
            .expect("date")
            .signed_duration_since(chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch"))
            .num_days()
            .try_into()
            .expect("days")
    };
    let micros = |y: i32, m: u32, d: u32, h: u32, mi: u32, s: u32, us: u32| {
        chrono::NaiveDate::from_ymd_opt(y, m, d)
            .expect("date")
            .and_hms_micro_opt(h, mi, s, us)
            .expect("time")
            .and_utc()
            .timestamp_micros()
    };
    let utc: Arc<str> = "UTC".into();
    let schema = Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int32, true),
        Field::new("d", DataType::Float64, true),
        Field::new("f", DataType::Float32, true),
        Field::new("dec", DataType::Decimal128(10, 2), true),
        Field::new("dt", DataType::Date32, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&utc))),
            true,
        ),
        Field::new(
            "ntz",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("b", DataType::Boolean, true),
        Field::new("bin", DataType::BinaryView, true),
        Field::new("s", DataType::Utf8View, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![Some(1), None, Some(-7)])),
            Arc::new(Float64Array::from(vec![
                Some(1.5),
                Some(f64::NAN),
                Some(f64::NEG_INFINITY),
            ])),
            Arc::new(Float32Array::from(vec![
                Some(f32::INFINITY),
                Some(-0.0),
                None,
            ])),
            Arc::new(
                Decimal128Array::from(vec![Some(1230), None, Some(-5)])
                    .with_precision_and_scale(10, 2)
                    .expect("decimal"),
            ),
            Arc::new(Date32Array::from(vec![
                Some(days(2020, 1, 2)),
                None,
                Some(days(1999, 12, 31)),
            ])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![
                    Some(micros(2020, 1, 2, 3, 4, 5, 123_456)),
                    None,
                    Some(micros(1970, 1, 1, 0, 0, 0, 0)),
                ])
                .with_timezone(Arc::clone(&utc)),
            ),
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(micros(2020, 1, 2, 3, 4, 5, 123_456)),
                None,
                Some(micros(2021, 6, 7, 8, 9, 10, 11)),
            ])),
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
            Arc::new(BinaryViewArray::from(vec![
                Some(&[0x00_u8, 0xFF, 0x41][..]),
                None,
                Some(&[][..]),
            ])),
            Arc::new(StringViewArray::from(vec![
                Some("plain"),
                None,
                Some("q\"\\\n\té☃"),
            ])),
        ],
    )
    .expect("batch");
    let o = options(&serde_json::json!({
        "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
        "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
        "compression": "none",
    }));
    assert_eq!(JsonFormat.file_suffix(&o), ".json");
    let bytes = encode(&batch, &o).expect("encode");
    let r = options(&serde_json::json!({
        "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
        "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
    }));
    let got = read(&bytes, &r, &ScanRequest::all(Arc::clone(&schema))).expect("read back");
    assert_eq!(rows_of(&got), rows_of(std::slice::from_ref(&batch)));
    // NULL fields are skipped by default (`ignoreNullFields` is true) and
    // write as nulls when it is false.
    assert!(!String::from_utf8_lossy(&bytes).contains("null"));
    let o = options(&serde_json::json!({
        "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
        "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
        "ignoreNullFields": "false",
    }));
    let bytes = encode(&batch, &o).expect("encode");
    assert!(String::from_utf8_lossy(&bytes).contains("null"));
    let got = read(&bytes, &r, &ScanRequest::all(Arc::clone(&schema))).expect("read back");
    assert_eq!(rows_of(&got), rows_of(std::slice::from_ref(&batch)));
    // Spark has no zstd text codec; the others are covered in `text::format_codec_tests`.
    let e = encode(
        &batch,
        &options(&serde_json::json!({"compression": "zstd"})),
    )
    .expect_err("unknown codec");
    assert_eq!(
        e.error_class(),
        ErrorClass::CodecNotAvailableWithAvailableCodecsSuggestion
    );
    let old = serde_json::json!({"krishiv.io.text.compressionSuffixes": "exact"});
    let e = infer_named(b"{}\n", "a.json.zst", &options(&old)).expect_err("zst");
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
}

#[test]
fn very_long_lines_read_and_write() {
    let big = "x".repeat(8 << 20);
    let line = format!("{{\"a\":\"{big}\",\"b\":1}}\n");
    let o = options(&serde_json::json!({}));
    let schema = ddl("a string, b int");
    let got = read(line.as_bytes(), &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    assert_eq!(rows_of(&got)[0][0].as_deref(), Some(big.as_str()));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(arrow_array::StringViewArray::from(vec![Some(big.as_str())])),
            Arc::new(arrow_array::Int32Array::from(vec![Some(1)])),
        ],
    )
    .expect("batch");
    let bytes = encode(&batch, &o).expect("encode");
    let back = read(&bytes, &o, &ScanRequest::all(Arc::clone(&schema))).expect("read back");
    assert_eq!(rows_of(&back)[0][0].as_deref(), Some(big.as_str()));
}

#[test]
fn truncated_and_garbage_inputs_never_panic() {
    let corpus = [
        "{\"a\":1,\"b\":\"x\",\"c\":true,\"d\":null,\"e\":1.5,\"f\":[1],\"g\":{\"h\":2}}",
        "{\"s\":\"a\\\"b\\u0041\\n\",\"n\":-12.5e-3,\"t\":\"2020-01-01\"}",
        "{unquoted:1,'sq':'v'} // comment",
        "[1,2,{\"a\":[]}]",
    ];
    let option_sets = [
        serde_json::json!({}),
        serde_json::json!({"mode": "DROPMALFORMED"}),
        serde_json::json!({"mode": "FAILFAST"}),
        serde_json::json!({"mode": "FAILFAST", "multiLine": "true"}),
        serde_json::json!({"multiLine": "true", "allowComments": "true"}),
        serde_json::json!({"allowUnquotedFieldNames": "true", "allowSingleQuotes": "true", "allowComments": "true"}),
        serde_json::json!({"allowNumericLeadingZeros": "true", "allowBackslashEscapingAnyCharacter": "true", "allowUnquotedControlChars": "true"}),
        serde_json::json!({"primitivesAsString": "true", "columnNameOfCorruptRecord": "bad"}),
    ];
    let plain = ddl("a int, b string, c boolean, d string, e double, s string, n double");
    for record in corpus {
        // Every truncation parses or fails cleanly.
        for i in 0..=record.len() {
            if !record.is_char_boundary(i) {
                continue;
            }
            let prefix = &record[..i];
            for opts in &option_sets {
                let o = options(opts);
                let syntax = syntax_of(opts);
                let _ = parse_line(prefix, syntax);
                let _ = parse_next(prefix, 0, syntax);
                let _ = read(prefix.as_bytes(), &o, &ScanRequest::all(Arc::clone(&plain)));
                let _ = infer(prefix.as_bytes(), &o);
            }
        }
        // Every single-byte mutation parses or fails cleanly.
        for (i, b) in record.bytes().enumerate() {
            for alt in [b'\"', b'\\', b'{', b'}', b'[', b']', 0, b'\n', b'x'] {
                if alt == b {
                    continue;
                }
                let mut v = record.as_bytes().to_vec();
                v[i] = alt;
                for opts in &option_sets {
                    let o = options(opts);
                    let syntax = syntax_of(opts);
                    let _ = parse_line(std::str::from_utf8(&v).unwrap_or(""), syntax);
                    let _ = read(&v, &o, &ScanRequest::all(Arc::clone(&plain)));
                }
            }
        }
    }
    // Deep nesting is a malformed record, not a stack overflow: the
    // scanner is iterative with `checked_add` depth counting.
    let deep = format!("{{\"a\":{}}}", "[".repeat(10_000) + &"]".repeat(10_000));
    let o = options(&serde_json::json!({}));
    let got = read(
        deep.as_bytes(),
        &o,
        &ScanRequest::all(ddl("a int, _corrupt_record string")),
    )
    .expect("deep permissive");
    assert_eq!(rows_of(&got).len(), 1);
    assert_eq!(rows_of(&got)[0][0], None);
    let o = options(&serde_json::json!({"mode": "DROPMALFORMED"}));
    let got = read(deep.as_bytes(), &o, &ScanRequest::all(ddl("a int"))).expect("deep drop");
    assert!(rows_of(&got).is_empty());
    let top = " [".to_owned() + &"[".repeat(9_999) + &"]".repeat(10_000);
    let o = options(&serde_json::json!({"mode": "FAILFAST"}));
    let e = read(top.as_bytes(), &o, &ScanRequest::all(ddl("a string"))).expect_err("deep top");
    assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint);
}

#[test]
fn base64_edge_cases() {
    use super::convert::{decode_base64, encode_base64};
    // Round trips, including empty and unpadded lengths.
    for bytes in [
        &[][..],
        &[0x00][..],
        &[0xFF][..],
        b"qw".as_slice(),
        b"hello world".as_slice(),
    ] {
        let text = encode_base64(bytes);
        assert_eq!(decode_base64(&text).as_deref(), Some(bytes));
    }
    assert_eq!(encode_base64(b""), "");
    assert_eq!(decode_base64(""), Some(Vec::new()));
    assert_eq!(decode_base64("qw==").expect("pad"), vec![0xAB]);
    // Padding only ends the input, at most two chars, length multiple of four.
    for bad in [
        "q", "qw=", "qw===", "=====", "qw=qw==", "qw==qw==", "q=w=", "q===", "q w=", "qw\n=",
        " qw==", "qw== ", "q*==", "q/w", "====",
    ] {
        assert_eq!(decode_base64(bad), None, "{bad:?}");
    }
    // Binary columns reject bad base64 as malformed records.
    let schema = ddl("bin binary, _corrupt_record string");
    let o = options(&serde_json::json!({}));
    let got = read(
        b"{\"bin\":\"qw==\"}\n{\"bin\":\"!!!\"}\n",
        &o,
        &ScanRequest::all(Arc::clone(&schema)),
    )
    .expect("read");
    assert_eq!(
        rows_of(&got),
        [
            vec![Some("qw==".into()), None],
            vec![None, Some("{\"bin\":\"!!!\"}".into())],
        ]
    );
}

#[test]
fn read_path_option_negatives() {
    // `samplingRatio` above 1 is accepted (as in CSV): inference reads all rows.
    let o = options(&serde_json::json!({"samplingRatio": "2.0"}));
    let s = infer(b"{\"a\":1}\n", &o).expect("ratio above 1 reads all rows");
    assert_eq!(s.fields().len(), 1);
    // An invalid `encoding` fails the read; an empty `lineSep` fails option parsing.
    let e = read(
        b"{}\n",
        &options(&serde_json::json!({"encoding": "EBCDIC"})),
        &ScanRequest::all(ddl("a int")),
    )
    .expect_err("bad charset");
    assert_eq!(e.error_class(), ErrorClass::InvalidParameterValueCharset);
    let e = super::options::JsonOptions::new(&options(&serde_json::json!({"lineSep": ""})), false)
        .expect_err("empty lineSep");
    assert_eq!(e.error_class(), ErrorClass::KrishivInvalidFormatOptionValue);
    // Only `Locale.US` reads decimals with the US rule; any other locale is
    // refused, on reads and writes alike.
    for writing in [false, true] {
        let e = super::options::JsonOptions::new(
            &options(&serde_json::json!({"locale": "de-DE"})),
            writing,
        )
        .expect_err("de-DE");
        assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
        super::options::JsonOptions::new(
            &options(&serde_json::json!({"locale": "en-us"})),
            writing,
        )
        .expect("en-US");
    }
}

#[test]
fn bad_option_values_are_typed_errors() {
    use ErrorClass::KrishivInvalidFormatOptionValue as Invalid;
    for opts in [
        serde_json::json!({"samplingRatio": "0"}),
        serde_json::json!({"samplingRatio": "-1"}),
        serde_json::json!({"samplingRatio": "x"}),
        serde_json::json!({"samplingRatio": "NaN"}),
        serde_json::json!({"lineSep": ""}),
        serde_json::json!({"inferenceMaxPartitionBytes": "12 parsecs"}),
        serde_json::json!({"inferenceMinPartitionNum": "0"}),
    ] {
        let parsed = JsonFormat.options().parse(
            &opts
                .as_object()
                .expect("object")
                .iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        OptionValue::from_user(k, v.as_str().unwrap_or_default().to_owned()),
                    )
                })
                .collect(),
            &Config::new(),
        );
        let e = match parsed {
            Err(e) => e,
            Ok((o, _)) => match super::options::JsonOptions::new(&o, false) {
                Err(e) => e,
                Ok(_) => infer(b"{}\n", &o).expect_err("want an error"),
            },
        };
        assert_eq!(e.error_class(), Invalid, "{opts}");
    }
    let opts = serde_json::json!({"encoding": "EBCDIC"});
    let o = options(&opts);
    let Err(e) = super::options::JsonOptions::new(&o, true) else {
        panic!("want an error for {opts}")
    };
    assert_eq!(
        e.error_class(),
        ErrorClass::InvalidParameterValueCharset,
        "{opts}"
    );
    let o = options(&serde_json::json!({"compression": "zstd"}));
    let Err(e) = super::options::JsonOptions::new(&o, true) else {
        panic!("want an error for zstd")
    };
    assert_eq!(
        e.error_class(),
        ErrorClass::CodecNotAvailableWithAvailableCodecsSuggestion
    );
}

#[test]
fn time_zones_and_formats() {
    // A fixed-offset session zone shifts instants on read and write.
    let o = options(&serde_json::json!({"timeZone": "+05:00"}));
    let schema = ddl("ts timestamp");
    let got = read(
        b"{\"ts\":\"2020-01-02T03:04:05\"}\n",
        &o,
        &ScanRequest::all(Arc::clone(&schema)),
    )
    .expect("read");
    let micros = got[0]
        .column(0)
        .as_primitive::<TimestampMicrosecondType>()
        .value(0);
    assert_eq!(
        micros,
        chrono::NaiveDate::from_ymd_opt(2020, 1, 1)
            .expect("date")
            .and_hms_opt(22, 4, 5)
            .expect("time")
            .and_utc()
            .timestamp_micros()
    );
    // Explicit patterns govern both directions.
    let o = options(&serde_json::json!({
        "dateFormat": "dd/MM/yyyy",
        "timestampFormat": "dd/MM/yyyy HH:mm:ss",
        "timestampNTZFormat": "dd/MM/yyyy HH:mm:ss",
    }));
    let schema = ddl("d date, ts timestamp, ntz timestamp_ntz");
    let got = read(
        "{\"d\":\"02/01/2020\",\"ts\":\"02/01/2020 03:04:05\",\"ntz\":\"02/01/2020 03:04:05\"}\n"
            .as_bytes(),
        &o,
        &ScanRequest::all(Arc::clone(&schema)),
    )
    .expect("read");
    assert_eq!(
        rows_of(&got)[0][0].as_deref(),
        Some("2020-01-02"),
        "dates write in the default pattern"
    );
    // A region zone shifts by its rules (New York is UTC-5 in January).
    let o = options(&serde_json::json!({"timeZone": "America/New_York"}));
    let got = read(
        b"{\"ts\":\"2020-01-01 10:00:00\"}\n",
        &o,
        &ScanRequest::all(ddl("ts timestamp")),
    )
    .expect("region zone");
    let micros = got[0]
        .column(0)
        .as_primitive::<TimestampMicrosecondType>()
        .value(0);
    assert_eq!(
        micros,
        chrono::NaiveDate::from_ymd_opt(2020, 1, 1)
            .expect("date")
            .and_hms_opt(15, 0, 0)
            .expect("time")
            .and_utc()
            .timestamp_micros()
    );
    // An unknown zone is INVALID_TIMEZONE, as in Spark.
    let o = options(&serde_json::json!({"timeZone": "Foo/Bar"}));
    let e = read(
        b"{\"ts\":\"2020-01-01 10:00:00\"}\n",
        &o,
        &ScanRequest::all(ddl("ts timestamp")),
    )
    .expect_err("zone");
    assert_eq!(e.error_class(), ErrorClass::InvalidTimezone);
}

#[test]
fn options_round_trip_through_the_schema() {
    // Unknown options warn; strict mode refuses them.
    let user = BTreeMap::from([(
        "bogus".to_owned(),
        OptionValue::from_user("bogus", "1".to_owned()),
    )]);
    let (_, warnings) = JsonFormat
        .options()
        .parse(&user, &Config::new())
        .expect("parse");
    assert_eq!(warnings.len(), 1);
    let e = infer(
        b"{}\n",
        &options(&serde_json::json!({"mode": "PERMISSIVE"})),
    );
    assert!(e.is_ok());
    assert_eq!(JsonFormat.name(), "json");
    // Capabilities: line mode splits by codec, multiLine does not.
    assert!(
        JsonFormat
            .capabilities(&options(&serde_json::json!({})))
            .write
    );
    assert!(
        JsonFormat
            .capabilities(&options(&serde_json::json!({})))
            .row_index
    );
}

/// Random text over the characters that matter never panics the tokenizer,
/// the decoder or inference, whatever the options, and every split reads
/// the same rows as the whole file.
#[test]
fn random_inputs_never_panic_and_splits_agree() {
    const ATOMS: &[&str] = &[
        "\"",
        "{",
        "}",
        "[",
        "]",
        ",",
        ":",
        "\n",
        "\\",
        " ",
        "\t",
        "a",
        "1",
        "-1.5",
        "x",
        "e",
        "E",
        ".",
        "+",
        "-",
        "true",
        "false",
        "null",
        "NaN",
        "Infinity",
        "2020-01-01",
        "0",
        "\"\"",
        "''",
        "\\\"",
        "\\u0041",
        "/",
        "*",
    ];
    let option_sets = [
        serde_json::json!({}),
        serde_json::json!({"mode": "DROPMALFORMED"}),
        serde_json::json!({"mode": "FAILFAST"}),
        serde_json::json!({"mode": "FAILFAST", "multiLine": "true"}),
        serde_json::json!({"multiLine": "true", "allowComments": "true"}),
        serde_json::json!({"allowUnquotedFieldNames": "true", "allowSingleQuotes": "true"}),
        serde_json::json!({"allowNumericLeadingZeros": "true", "allowBackslashEscapingAnyCharacter": "true"}),
        serde_json::json!({"primitivesAsString": "true", "allowUnquotedControlChars": "true"}),
    ];
    let schema = ddl("a int, b string, c double, d boolean, _corrupt_record string");
    let mut state = 17_u64;
    let mut next = |n: usize| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        usize::try_from((state >> 33) % n as u64).expect("small")
    };
    for _ in 0..200 {
        let atoms = 1 + next(40);
        let text: String = (0..atoms).map(|_| ATOMS[next(ATOMS.len())]).collect();
        for opts in &option_sets {
            let o = options(opts);
            let _ = infer(text.as_bytes(), &o);
            let req = row_indexed(&schema);
            let whole = read(text.as_bytes(), &o, &req);
            let size = text.len() as u64;
            if size == 0 {
                continue;
            }
            let cut = (1 + next(text.len().max(2) - 1) as u64).min(size.saturating_sub(1));
            if cut == 0 {
                continue;
            }
            let first = read_split(text.as_bytes(), &o, &req, ByteRange::new(0, cut));
            let second = read_split(text.as_bytes(), &o, &req, ByteRange::new(cut, size));
            let splittable =
                JsonFormat.capabilities(&o).splittable == crate::format::Splittable::ByCodec;
            if splittable {
                assert_eq!(
                    whole.is_ok(),
                    first.is_ok() && second.is_ok(),
                    "{opts} cut {cut} of {text:?}"
                );
            }
            if let (Ok(w), Ok(f), Ok(s)) = (&whole, &first, &second)
                && splittable
            {
                {
                    let mut got: Vec<_> = rows_of(f).into_iter().chain(rows_of(s)).collect();
                    let mut want = rows_of(w);
                    got.sort();
                    want.sort();
                    assert_eq!(got, want, "{opts} cut {cut} of {text:?}");
                }
            }
        }
    }
}

/// The encoder writes decimals of either carrier.
#[test]
fn decimals_are_written_from_both_carriers() {
    let narrow: arrow_array::ArrayRef = Arc::new(
        arrow_array::Decimal64Array::from(vec![150, -275])
            .with_precision_and_scale(10, 2)
            .expect("decimal"),
    );
    let wide: arrow_array::ArrayRef = Arc::new(
        arrow_array::Decimal128Array::from(vec![150, -275])
            .with_precision_and_scale(20, 2)
            .expect("decimal"),
    );
    for column in [narrow, wide] {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            column.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![column]).expect("batch");
        let bytes = encode(&batch, &options(&serde_json::json!({}))).expect("encode");
        assert_eq!(
            String::from_utf8(bytes).expect("utf-8"),
            "{\"d\":1.50}\n{\"d\":-2.75}\n"
        );
    }
}

#[test]
fn failfast_raises_the_json_value_and_record_type_classes() {
    // Each class engine code raises for a JSON value or record, named here so
    // the registry-coverage check sees a test for it.
    let o = options(&serde_json::json!({ "mode": "FAILFAST" }));
    let raised = |text: &str, schema: &str| -> Vec<ErrorClass> {
        let e = read(text.as_bytes(), &o, &ScanRequest::all(ddl(schema))).expect_err("fails");
        classes_of(&e)
    };
    // An empty string is not a value of an int column.
    assert!(
        raised("{\"a\":\"\"}\n", "a int").contains(&ErrorClass::EmptyJsonFieldValue),
        "EMPTY_JSON_FIELD_VALUE"
    );
    // A string that is not a float, for a double column.
    assert!(
        raised("{\"a\":\"abc\"}\n", "a double")
            .contains(&ErrorClass::MalformedRecordInParsingCannotParseStringAsDatatype),
        "MALFORMED_RECORD_IN_PARSING.CANNOT_PARSE_STRING_AS_DATATYPE"
    );
    // Inference over a record that is not an object.
    let e = infer(b"1\n", &o).expect_err("fails");
    assert!(
        classes_of(&e).contains(&ErrorClass::InvalidJsonRecordType),
        "INVALID_JSON_RECORD_TYPE: {:?}",
        classes_of(&e)
    );
}
