// SPDX-License-Identifier: Apache-2.0
//! Every table of `tests/fixtures/spark-{3.5.9,4.2.0}/hive-text.json`, read whole and in small splits.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use bytes::Bytes;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::datetime::resolve_zone;
use serde_json::Value;

use super::HiveTextFormat;
use super::value::CHAR_VARCHAR_KEY;
use crate::format::{FileFormat, FileMetadata, Step};
use crate::io::ByteRange;
use crate::options::FormatOptions;
use crate::request::{ColumnPath, ScanRequest};
use crate::text::TextMetadata;
use crate::text::codec::Codec;

/// The pieces of `s` between top-level commas.
fn pieces(s: &str) -> Vec<&str> {
    let (mut out, mut depth, mut from) = (Vec::new(), 0, 0);
    for (i, c) in s.char_indices() {
        match c {
            '<' | '(' => depth += 1,
            '>' | ')' => depth -= 1,
            ',' if depth == 0 => {
                out.push(s[from..i].trim());
                from = i + 1;
            }
            _ => {}
        }
    }
    out.push(s[from..].trim());
    out
}

/// A field of the type a DDL text names, `CHAR` and `VARCHAR` as the reader takes them.
fn field(name: &str, ddl: &str) -> Field {
    let upper = ddl.to_uppercase();
    let inner = |head: &str| {
        upper
            .starts_with(head)
            .then(|| &ddl[head.len()..ddl.len() - 1])
    };
    if upper.starts_with("CHAR(") || upper.starts_with("VARCHAR(") {
        let metadata = HashMap::from([(CHAR_VARCHAR_KEY.to_owned(), upper)]);
        return Field::new(name, DataType::Utf8View, true).with_metadata(metadata);
    }
    let dt = if let Some(item) = inner("ARRAY<") {
        DataType::List(Arc::new(field("element", item)))
    } else if let Some(kv) = inner("MAP<") {
        let kv = pieces(kv);
        let key = field("key", kv[0]).with_nullable(false);
        let entries = Fields::from(vec![key, field("value", kv[1])]);
        let entries = Field::new("entries", DataType::Struct(entries), false);
        DataType::Map(Arc::new(entries), false)
    } else if let Some(fields) = inner("STRUCT<") {
        let fields = pieces(fields).into_iter().map(|f| {
            let (name, ddl) = f.split_once(':').expect("a struct field");
            field(name, ddl)
        });
        DataType::Struct(fields.collect())
    } else {
        krishiv_types::parse_data_type(ddl)
            .expect("a type")
            .to_arrow()
    };
    Field::new(name, dt, true)
}

/// The columns a case declares; `OpenCSVSerde` makes each a string.
fn schema(case: &Value, csv: bool) -> SchemaRef {
    let ddl = case["ddl"].as_str().expect("ddl");
    let from = ddl.find('(').expect("columns") + 1;
    let mut depth = 1;
    let end = ddl[from..]
        .find(|c| {
            depth += i32::from(c == '(') - i32::from(c == ')');
            depth == 0
        })
        .expect("columns end");
    let columns = pieces(&ddl[from..from + end]).into_iter().map(|c| {
        let (name, ddl) = c.split_once(' ').expect("a column");
        field(name, if csv { "STRING" } else { ddl })
    });
    Arc::new(Schema::new(columns.collect::<Vec<_>>()))
}

fn options(pairs: &[(&str, &str)]) -> FormatOptions {
    let user: BTreeMap<String, OptionValue> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, (*v).to_owned())))
        .collect();
    let parsed = HiveTextFormat.options().parse(&user, &Config::new());
    parsed.expect("options").0
}

/// The options a catalog gives: the serde's properties, the table's over them.
fn options_of(case: &Value) -> (FormatOptions, bool) {
    let csv = case["serde"]
        .as_str()
        .expect("serde")
        .ends_with("OpenCSVSerde");
    let mut all = BTreeMap::from([("serde", if csv { "csv" } else { "lazy" })]);
    for from in ["serde_parameters", "table_parameters"] {
        for (k, v) in case[from].as_object().expect("parameters") {
            all.insert(k, v.as_str().expect("text"));
        }
    }
    (options(&all.into_iter().collect::<Vec<_>>()), csv)
}

/// Reads a file in splits of `split` bytes.
fn read(
    name: &str,
    bytes: &[u8],
    o: &FormatOptions,
    req: &ScanRequest,
    split: u64,
) -> Result<Vec<RecordBatch>, KrishivError> {
    let m: Arc<dyn FileMetadata> = Arc::new(TextMetadata {
        size: bytes.len() as u64,
        codec: Codec::of_path(name, super::SUFFIXES),
    });
    let mut out = Vec::new();
    let mut at = 0;
    let fail = |e: crate::error::FormatError| e.into_error(name);
    while at < bytes.len() as u64 {
        let range = ByteRange::new(at, (at + split).min(bytes.len() as u64));
        at = range.end;
        let units = HiveTextFormat
            .plan_units(m.as_ref(), &range, req)
            .map_err(fail)?;
        let mut d = super::decode::HiveTextDecoder::new(&m, &units, req, o).map_err(fail)?;
        let d: &mut dyn crate::format::Decoder = &mut d;
        loop {
            match d.step().map_err(fail)? {
                Step::Done => break,
                Step::Batch(b) => out.push(b),
                Step::NeedData(ranges) => {
                    let data = ranges.into_iter().map(|r| {
                        let (a, b) = (usize::try_from(r.start), usize::try_from(r.end));
                        let part = &bytes[a.expect("start")..b.expect("end")];
                        (r, Bytes::copy_from_slice(part))
                    });
                    d.push(data.collect()).map_err(fail)?;
                }
            }
        }
    }
    Ok(out)
}

/// The value at `i` as the fixture writes it (a string inside a nested value in quotes).
fn shown(a: &dyn Array, i: usize, nested: bool) -> Option<String> {
    (!a.is_null(i)).then(|| shown_value(a, i, nested))
}

/// [`shown`] for a value that is not NULL.
fn shown_value(a: &dyn Array, i: usize, nested: bool) -> String {
    let part = |a: &dyn Array, i| shown(a, i, true).unwrap_or_else(|| "null".to_owned());
    let list = |v: &dyn Array| {
        (0..v.len())
            .map(|j| part(v, j))
            .collect::<Vec<_>>()
            .join(",")
    };
    let quoted = |s: String| {
        if nested {
            Value::String(s).to_string()
        } else {
            s
        }
    };
    let float = |v: String| {
        if nested && v == "NaN" {
            "\"NaN\"".to_owned()
        } else {
            v
        }
    };
    match a.data_type() {
        DataType::Boolean => a.as_boolean().value(i).to_string(),
        DataType::Int8 => a.as_primitive::<Int8Type>().value(i).to_string(),
        DataType::Int16 => a.as_primitive::<Int16Type>().value(i).to_string(),
        DataType::Int32 => a.as_primitive::<Int32Type>().value(i).to_string(),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(i).to_string(),
        DataType::Float32 => float(krishiv_kernels::text::java_float_string32(
            a.as_primitive::<Float32Type>().value(i),
        )),
        DataType::Float64 => float(krishiv_kernels::text::java_double_string(
            a.as_primitive::<Float64Type>().value(i),
        )),
        DataType::Decimal64(_, scale) | DataType::Decimal128(_, scale) => {
            let v = crate::csv::convert::decimal_at(a, i);
            let wide = arrow_array::PrimitiveArray::<Decimal128Type>::from(vec![v])
                .with_precision_and_scale(38, *scale)
                .expect("a decimal");
            wide.value_as_string(0)
        }
        DataType::Date32 => {
            let day = a.as_primitive::<Date32Type>().value_as_date(i);
            quoted(day.expect("a date").format("%Y-%m-%d").to_string())
        }
        DataType::Timestamp(..) => {
            // Read in UTC; the fixture's JVM was in Berlin and its session in New York.
            let zone = |id| resolve_zone(id).expect("a zone");
            let local = a.as_primitive::<TimestampMicrosecondType>().value(i);
            let second = local.div_euclid(1_000_000);
            let utc = second - i64::from(zone("Europe/Berlin").offset_for_local(second));
            let there = utc + i64::from(zone("America/New_York").offset_at_utc(utc));
            let micros = u32::try_from(local.rem_euclid(1_000_000)).expect("micros");
            let t = chrono::DateTime::from_timestamp(there, micros * 1000).expect("a time");
            let text = t.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
            text.trim_end_matches('0').trim_end_matches('.').to_owned()
        }
        DataType::BinaryView | DataType::Binary => {
            let bytes = if let Some(v) = a.as_binary_view_opt() {
                v.value(i)
            } else {
                a.as_binary::<i32>().value(i)
            };
            crate::text::Charset::Utf8.decode(bytes).into_owned()
        }
        DataType::Utf8View => quoted(a.as_string_view().value(i).to_owned()),
        DataType::List(_) => format!("[{}]", list(&a.as_list::<i32>().value(i))),
        DataType::Map(..) => {
            let kv = a.as_map().value(i);
            let entries = (0..kv.len()).map(|j| {
                // `to_json` writes a date key as its day number.
                let key = match kv.column(0).as_primitive_opt::<Date32Type>() {
                    Some(days) => days.value(j).to_string(),
                    None => shown(kv.column(0), j, false).expect("a key"),
                };
                format!("{}:{}", Value::String(key), part(kv.column(1), j))
            });
            format!("{{{}}}", entries.collect::<Vec<_>>().join(","))
        }
        DataType::Struct(fields) => {
            let fields = fields.iter().zip(a.as_struct().columns());
            let fields = fields.map(|(f, c)| format!("\"{}\":{}", f.name(), part(c, i)));
            format!("{{{}}}", fields.collect::<Vec<_>>().join(","))
        }
        other => panic!("{other}"),
    }
}

/// Rows as the fixture has them: a nested column inside `{"v":...}`.
fn rows(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let cell = |c: &dyn Array, i| {
        if c.data_type().is_nested() {
            let v = shown(c, i, true).unwrap_or_else(|| "null".to_owned());
            Some(format!("{{\"v\":{v}}}"))
        } else {
            shown(c, i, false)
        }
    };
    let of = |b: &RecordBatch| {
        (0..b.num_rows())
            .map(|i| b.columns().iter().map(|c| cell(c, i)).collect())
            .collect::<Vec<_>>()
    };
    batches.iter().flat_map(of).collect()
}

/// Expected text on the terms of this test: the two Spark versions print some floats and zeros apart.
fn normal(dt: &DataType, text: &str) -> String {
    use krishiv_kernels::text::{
        java_double_string, java_float_string32, java_parse_double, java_parse_float,
    };
    match dt {
        DataType::Float32 => java_float_string32(java_parse_float(text).expect("a float")),
        DataType::Float64 => java_double_string(java_parse_double(text).expect("a double")),
        DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
            let s = u8::try_from(*s).expect("a scale");
            let v = krishiv_kernels::text::java_parse_decimal(text, *p, s).expect("a decimal");
            let v = arrow_array::PrimitiveArray::<Decimal128Type>::from(vec![v])
                .with_precision_and_scale(38, i8::try_from(s).expect("a scale"));
            v.expect("a decimal").value_as_string(0)
        }
        _ => text.to_owned(),
    }
}

/// Files Hive reads, by name: not those that start with `_` or `.`.
fn files(case: &Value) -> Vec<(&str, Vec<u8>)> {
    let all = case["files"].as_object().expect("files");
    let latin1 = |s: &str| {
        s.chars()
            .map(|c| u8::try_from(c).expect("a byte"))
            .collect()
    };
    all.iter()
        .filter(|(name, _)| !name.starts_with(['_', '.']))
        .map(|(name, bytes)| (name.as_str(), latin1(bytes.as_str().expect("bytes"))))
        .collect()
}

fn check(version: &str) {
    let path = format!(
        "{}/../../tests/fixtures/spark-{version}/hive-text.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let fixture: Value =
        serde_json::from_slice(&std::fs::read(path).expect("fixture")).expect("json");
    let mut wrong = Vec::new();
    let mut compared = 0;
    for (name, case) in fixture["cases"].as_object().expect("cases") {
        if case.get("refused").is_some() {
            continue;
        }
        let (o, csv) = options_of(case);
        let schema = schema(case, csv);
        let req = ScanRequest::all(Arc::clone(&schema));
        let read_all = |split| -> Result<_, KrishivError> {
            let mut out = Vec::new();
            for (file, bytes) in files(case) {
                out.extend(rows(&read(file, &bytes, &o, &req, split)?));
            }
            Ok(out)
        };
        // Refused here, documented in the module or the design note; a file that breaks fails in both.
        let refused = name.starts_with("timestamp_formats") || name == "option_encoding_gbk";
        if refused || case.get("error").is_some() {
            assert!(read_all(u64::MAX / 2).is_err(), "{name} is not refused");
            continue;
        }
        let expected: Vec<Vec<Option<String>>> = case["rows"]
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| {
                let cells = row.as_array().expect("a row").iter().zip(schema.fields());
                cells
                    .map(|(v, f)| v.as_str().map(|v| normal(f.data_type(), v)))
                    .collect()
            })
            .collect();
        for split in [u64::MAX / 2, 7, 64] {
            // A long file in tiny splits says nothing more.
            if split == 7 && files(case).iter().any(|(_, b)| b.len() > 4000) {
                continue;
            }
            let got = read_all(split).expect(name);
            compared += got.len();
            if got.len() != expected.len() {
                wrong.push(format!(
                    "{name}/{split}: {} rows, not {}",
                    got.len(),
                    expected.len()
                ));
            }
            let lines = got.iter().zip(&expected).enumerate();
            wrong.extend(
                lines
                    .filter(|(_, (g, e))| g != e)
                    .take(12)
                    .map(|(i, (g, e))| format!("{name}/{split} row {i}: {g:?}, not {e:?}")),
            );
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    assert!(compared > 5000, "{compared} rows compared");
}

#[test]
fn reads_what_spark_4_2_reads() {
    check("4.2.0");
}

#[test]
fn reads_what_spark_3_5_reads() {
    check("3.5.9");
}

fn table(columns: &[(&str, &str)]) -> SchemaRef {
    let fields: Vec<Field> = columns.iter().map(|(n, t)| field(n, t)).collect();
    Arc::new(Schema::new(fields))
}

#[test]
fn the_last_field_of_a_struct_takes_the_rest_of_its_text() {
    let o = options(&[
        ("field.delim", ","),
        ("serialization.last.column.takes.rest", "true"),
    ]);
    let req = ScanRequest::all(table(&[("s", "STRUCT<x:INT,y:STRING>"), ("c", "STRING")]));
    let out = read("f", b"1\x02p\x02extra,c,d\n", &o, &req, 100).unwrap();
    assert_eq!(
        rows(&out),
        [[
            Some(r#"{"v":{"x":1,"y":"p\u0002extra"}}"#.into()),
            Some("c,d".into())
        ]]
    );
}

#[test]
fn reads_only_the_columns_asked_for_and_the_row_index() {
    let o = options(&[("field.delim", ",")]);
    let schema = table(&[
        ("a", "INT"),
        ("s", "STRUCT<x:INT,y:STRING>"),
        ("c", "STRING"),
    ]);
    let paths = vec![
        ColumnPath::new("c"),
        ColumnPath(vec!["s".to_owned(), "y".to_owned()]),
    ];
    let mut req = ScanRequest::new(schema, paths);
    req.metadata_cols.row_index = true;
    let bytes = b"1,5\x02p,x\n2,6\x02q,y\n3\n";
    for split in [100, 5] {
        let got = rows(&read("f", bytes, &o, &req, split).expect("rows"));
        let line = |c: Option<&str>, s: &str, i: &str| {
            vec![c.map(str::to_owned), Some(s.to_owned()), Some(i.to_owned())]
        };
        let expected = vec![
            line(Some("x"), r#"{"v":{"y":"p"}}"#, "0"),
            line(Some("y"), r#"{"v":{"y":"q"}}"#, "1"),
            line(None, r#"{"v":null}"#, "2"),
        ];
        assert_eq!(got, expected, "splits of {split}");
    }
}

#[test]
fn refuses_what_it_cannot_read_as_hive_does() {
    let deep = format!("{}INT{}", "ARRAY<".repeat(8), ">".repeat(8));
    let time = [("timestamp.formats", "yyyy")];
    let cases: &[(&[(&str, &str)], &str)] = &[
        (&[], &deep),
        (&[], "TIMESTAMP_NTZ"),
        (&time, "TIMESTAMP"),
        (&time, "MAP<TIMESTAMP,INT>"),
        (&[("serialization.encoding", "GBK")], "INT"),
        (&[("serialization.encoding", "UTF-16")], "INT"),
        (&[("serde", "csv"), ("quoteChar", "")], "STRING"),
        (&[("serde", "csv"), ("quoteChar", ",")], "STRING"),
    ];
    for (o, ddl) in cases {
        let req = ScanRequest::all(table(&[("a", ddl)]));
        let e = read("f", b"1\n", &options(o), &req, 100).expect_err(ddl);
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{ddl}"
        );
    }
    // The property matters only to a timestamp column.
    let req = ScanRequest::all(table(&[("a", "INT")]));
    assert!(read("f", b"1\n", &options(&time), &req, 100).is_ok());
}
