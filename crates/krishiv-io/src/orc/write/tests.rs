// SPDX-License-Identifier: Apache-2.0
//! Files written by the ORC writer and read back by the reader of this crate.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringViewBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal64Array, Decimal128Array,
    DictionaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    RecordBatch, StringViewArray, StructArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::config::Config;
use krishiv_common::secret::OptionValue;

use super::super::format::OrcFormat;
use super::super::format_tests::Env;
use super::OrcEncoder;
use crate::format::{Encoder, FileFormat};
use crate::options::FormatOptions;
use crate::request::{ColumnPath, ScanRequest};

fn options(pairs: &[(&str, &str)]) -> FormatOptions {
    let given: BTreeMap<String, OptionValue> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, *v)))
        .collect();
    let schema = OrcFormat.options();
    schema.parse(&given, &Config::new()).unwrap().0
}

/// Writes `batches`, each as its own stripe when `flush` is set.
fn encode(schema: &SchemaRef, batches: &[RecordBatch], codec: &str, flush: bool) -> Vec<u8> {
    let o = options(&[("compression", codec)]);
    let mut e = Box::new(OrcEncoder::new(schema, &o).unwrap());
    let mut file = Vec::new();
    for b in batches {
        e.write(b).unwrap();
        if flush {
            e.flush().unwrap();
        }
        if let Some(bytes) = e.take_bytes() {
            file.extend_from_slice(&bytes);
        }
    }
    let written = e.finish().unwrap();
    file.extend_from_slice(&written.tail);
    file
}

fn read(bytes: &[u8]) -> RecordBatch {
    let env = Env::new();
    let file = env.put("written.orc", bytes);
    let m = env.metadata(&file).unwrap();
    let schema = m.schema();
    let columns = schema.fields().iter();
    let projection = columns.map(|f| ColumnPath::new(f.name())).collect();
    let req = ScanRequest::new(Arc::clone(&schema), projection);
    let batches = env.scan(&file, &req);
    let schema = batches.first().map_or(schema, RecordBatch::schema);
    arrow_select::concat::concat_batches(&schema, &batches).unwrap()
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns
        .into_iter()
        .map(|(n, a)| (Field::new(n, a.data_type().clone(), true), a))
        .unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

/// Every flat type, with a null in the second row.
fn flat() -> RecordBatch {
    let ts = vec![Some(1_766_620_800_123_456), None, Some(-86_400_000_000)];
    let price = Decimal64Array::from(vec![Some(-12_345), None, Some(i64::from(i32::MAX))])
        .with_precision_and_scale(12, 2)
        .unwrap();
    let wide = Decimal128Array::from(vec![Some(-(10_i128.pow(37))), None, Some(7)])
        .with_precision_and_scale(38, 6)
        .unwrap();
    batch(vec![
        (
            "bool",
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
        ),
        (
            "byte",
            Arc::new(Int8Array::from(vec![Some(i8::MIN), None, Some(i8::MAX)])),
        ),
        (
            "short",
            Arc::new(Int16Array::from(vec![Some(i16::MIN), None, Some(i16::MAX)])),
        ),
        (
            "int",
            Arc::new(Int32Array::from(vec![Some(i32::MIN), None, Some(i32::MAX)])),
        ),
        (
            "long",
            Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(i64::MAX)])),
        ),
        (
            "float",
            Arc::new(Float32Array::from(vec![
                Some(-0.5),
                None,
                Some(f32::INFINITY),
            ])),
        ),
        (
            "double",
            Arc::new(Float64Array::from(vec![Some(1e300), None, Some(-2.25)])),
        ),
        (
            "text",
            Arc::new(StringViewArray::from(vec![
                Some(""),
                None,
                Some("grüße, longer than twelve"),
            ])),
        ),
        (
            "bytes",
            Arc::new(BinaryViewArray::from(vec![
                Some(&b"\0\xff"[..]),
                None,
                Some(&b""[..]),
            ])),
        ),
        (
            "date",
            Arc::new(Date32Array::from(vec![Some(-719_162), None, Some(20_447)])),
        ),
        ("price", Arc::new(price)),
        ("wide", Arc::new(wide)),
        (
            "instant",
            Arc::new(TimestampMicrosecondArray::from(ts.clone()).with_timezone("UTC")),
        ),
        ("local", Arc::new(TimestampMicrosecondArray::from(ts))),
    ])
}

fn nested() -> RecordBatch {
    let mut list = ListBuilder::new(Int32Builder::new());
    list.append_value([Some(1), None, Some(3)]);
    list.append_null();
    list.append_value([]);
    let mut map = MapBuilder::new(None, StringViewBuilder::new(), Int32Builder::new());
    map.keys().append_value("a");
    map.values().append_value(1);
    map.keys().append_value("b");
    map.values().append_null();
    map.append(true).unwrap();
    map.append(true).unwrap();
    map.append(false).unwrap();
    let inner: ArrayRef = Arc::new(Int64Array::from(vec![Some(5), Some(6), None]));
    let fields = vec![Field::new("x", DataType::Int64, true)];
    let nulls = vec![true, false, true].into();
    let row = StructArray::try_new(fields.into(), vec![inner], Some(nulls)).unwrap();
    batch(vec![
        ("list", Arc::new(list.finish())),
        ("map", Arc::new(map.finish())),
        ("row", Arc::new(row)),
    ])
}

/// The rows of each column as text: the reader may choose another width or field name.
fn text(b: &RecordBatch) -> Vec<Vec<String>> {
    fn cell(a: &ArrayRef, i: usize) -> String {
        if a.is_null(i) {
            return "null".to_owned();
        }
        let row = a.slice(i, 1);
        if let Some(l) = row.as_list_opt::<i32>() {
            let v = l.value(0);
            return format!(
                "{:?}",
                (0..v.len()).map(|j| cell(&v, j)).collect::<Vec<_>>()
            );
        }
        if let Some(m) = row.as_map_opt() {
            let e: ArrayRef = Arc::new(m.value(0));
            return format!(
                "{:?}",
                (0..e.len()).map(|j| cell(&e, j)).collect::<Vec<_>>()
            );
        }
        if let Some(s) = row.as_struct_opt() {
            return format!(
                "{:?}",
                s.columns().iter().map(|c| cell(c, 0)).collect::<Vec<_>>()
            );
        }
        format!("{row:?}")
    }
    let columns = b.columns().iter();
    columns
        .map(|c| (0..c.len()).map(|i| cell(c, i)).collect())
        .collect()
}

#[test]
fn flat_types_come_back_with_every_codec() {
    let b = flat();
    for codec in [
        "none",
        "uncompressed",
        "snappy",
        "zlib",
        "lz4",
        "zstd",
        "ZSTD",
    ] {
        let back = read(&encode(&b.schema(), std::slice::from_ref(&b), codec, false));
        assert_eq!(text(&back), text(&b), "{codec}");
        for (read, wrote) in back.schema().fields().iter().zip(b.schema().fields()) {
            assert_eq!(read.data_type(), wrote.data_type(), "{}", wrote.name());
        }
    }
}

#[test]
fn nested_types_come_back() {
    let b = nested();
    let back = read(&encode(
        &b.schema(),
        std::slice::from_ref(&b),
        "zstd",
        false,
    ));
    assert_eq!(text(&back), text(&b));
}

/// A slice starts in the middle of its offsets and of its validity bits.
#[test]
fn slices_of_nested_arrays_come_back() {
    for b in [flat(), nested()] {
        let part = b.slice(1, 2);
        let back = read(&encode(
            &b.schema(),
            std::slice::from_ref(&part),
            "none",
            false,
        ));
        assert_eq!(text(&back), text(&part));
    }
}

#[test]
fn many_rows_in_several_stripes_keep_their_order() {
    let make = |from: i64| {
        let ids = Int64Array::from_iter_values(from..from + 10_000);
        let names = (from..from + 10_000).map(|i| (i % 7 != 0).then(|| format!("name {i}")));
        let at = (from..from + 10_000).map(|i| Some(i * 1_000_003));
        batch(vec![
            ("id", Arc::new(ids)),
            ("name", Arc::new(names.collect::<StringViewArray>())),
            (
                "at",
                Arc::new(
                    at.collect::<TimestampMicrosecondArray>()
                        .with_timezone("UTC"),
                ),
            ),
        ])
    };
    let batches = [make(0), make(10_000), make(20_000)];
    let back = read(&encode(&batches[0].schema(), &batches, "zstd", true));
    let ids = back.column(0).as_primitive::<Int64Type>().values().to_vec();
    assert_eq!(ids, (0..30_000).collect::<Vec<i64>>());
    let names = back.column(1).as_string_view();
    assert!(names.is_null(7));
    assert_eq!(names.value(29_999), "name 29999");
    let at = back.column(2).as_primitive::<TimestampMicrosecondType>();
    assert_eq!(at.value(29_999), 29_999 * 1_000_003);
}

#[test]
fn a_file_without_rows_keeps_its_schema() {
    let b = flat();
    let back = read(&encode(&b.schema(), &[], "zstd", false));
    assert_eq!(back.num_rows(), 0);
    assert_eq!(back.schema().fields().len(), b.num_columns());
}

#[test]
fn dictionary_arrays_are_written_as_their_values() {
    let d: DictionaryArray<arrow_array::types::Int32Type> =
        vec![Some("a"), None, Some("b"), Some("a")]
            .into_iter()
            .collect();
    let b = batch(vec![("d", Arc::new(d))]);
    let back = read(&encode(
        &b.schema(),
        std::slice::from_ref(&b),
        "zstd",
        false,
    ));
    let got: Vec<_> = back.column(0).as_string_view().iter().collect();
    assert_eq!(got, [Some("a"), None, Some("b"), Some("a")]);
}

#[test]
fn a_string_stored_as_binary_is_written_as_a_string() {
    let field = krishiv_types::DataType::String
        .to_arrow_field_with_storage("s", DataType::BinaryView, true)
        .unwrap();
    let values = BinaryViewArray::from_iter([Some(b"abc".as_slice()), None]);
    let schema = Arc::new(Schema::new(vec![field]));
    let b = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();
    let back = read(&encode(
        &b.schema(),
        std::slice::from_ref(&b),
        "zstd",
        false,
    ));
    let got: Vec<_> = back.column(0).as_string_view().iter().collect();
    assert_eq!(got, [Some("abc"), None]);
}

#[test]
fn a_string_bound_that_is_not_utf8_is_left_out_of_the_statistics() {
    let field = krishiv_types::DataType::String
        .to_arrow_field_with_storage("s", DataType::BinaryView, true)
        .unwrap();
    let long = [0xff_u8; 2000];
    for value in [b"\xff".as_slice(), &long] {
        let values = BinaryViewArray::from_iter([Some(b"a".as_slice()), Some(value)]);
        let schema = Arc::new(Schema::new(vec![field.clone()]));
        let b = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();
        let bytes = encode(&b.schema(), std::slice::from_ref(&b), "zstd", false);
        // The footer's statistics decode: they hold no string that is not UTF-8.
        let env = Env::new();
        let file = env.put("written.orc", &bytes);
        env.metadata(&file).unwrap();
    }
}

#[test]
fn a_batch_of_another_type_is_an_error() {
    let b = batch(vec![("a", Arc::new(Int32Array::from(vec![1])))]);
    let other = batch(vec![("a", Arc::new(Int64Array::from(vec![1])))]);
    let mut e = OrcEncoder::new(&b.schema(), &options(&[])).unwrap();
    assert!(e.write(&other).is_err());
}

#[test]
fn the_codec_names_the_file() {
    let suffix = |pairs: &[(&str, &str)]| OrcFormat.file_suffix(&options(pairs));
    assert_eq!(suffix(&[]), ".zstd.orc");
    assert_eq!(suffix(&[("orc.compress", "SNAPPY")]), ".snappy.orc");
    let both = [("orc.compress", "zlib"), ("compression", "none")];
    assert_eq!(suffix(&both), ".orc");
}

#[test]
fn unknown_and_unsupported_codecs_are_refused() {
    let schema = Arc::new(Schema::empty());
    for codec in ["lzo", "brotli", "gzip"] {
        let e = OrcFormat.check_write(&schema, &options(&[("compression", codec)]));
        assert!(e.is_err(), "{codec}");
    }
}
