// SPDX-License-Identifier: Apache-2.0
//! The file-type to table-type matrix: Spark's own files read as each type.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{
    ArrayRef, BinaryArray, Date32Array, Decimal128Array, Int8Array, Int16Array, Int32Array,
    Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Fields, IntervalUnit, Schema, TimeUnit};

use super::tests::{Env, write};
use crate::ScanRequest;
use parquet::data_type::{FixedLenByteArray, FixedLenByteArrayType};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

fn shown(batches: &[RecordBatch]) -> String {
    let Some(b) = batches.first() else {
        return "[]".into();
    };
    format!("{:?}", b.column(0))
        .replace('\n', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn file(env: &Env, name: &str, col: ArrayRef) -> crate::FileRef {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "c",
        col.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![col]).unwrap();
    env.put(name, write(&[batch], WriterProperties::builder().build()))
}

fn reads(env: &Env, f: &crate::FileRef, ty: DataType) -> Option<String> {
    let o = env.options(&[]);
    let schema = Arc::new(Schema::new(vec![Field::new("c", ty, true)]));
    env.scan(f, &ScanRequest::all(schema), &o)
        .ok()
        .map(|b| shown(&b))
}

fn dec(p: u8, v: i128) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(vec![v])
            .with_precision_and_scale(p, 2)
            .unwrap(),
    )
}

/// Spark 4.0.5 - 4.3.0 read these file types as the table types (a real run, the matrix of
/// 2026-12-01); the rest of the matrix is the mismatch every reader already gave.
#[test]
fn the_type_changes_spark_reads_are_read_and_the_rest_refused() {
    use DataType as D;
    let env = Env::new();
    let date = file(&env, "d.parquet", Arc::new(Date32Array::from(vec![18262])));
    let int = file(&env, "i.parquet", Arc::new(Int32Array::from(vec![1])));
    let small = file(&env, "s.parquet", Arc::new(Int16Array::from(vec![1])));
    let tiny = file(&env, "t.parquet", Arc::new(Int8Array::from(vec![1])));
    let ntz = file(
        &env,
        "n.parquet",
        Arc::new(TimestampMicrosecondArray::from(vec![1_577_836_800_000_000])),
    );
    let d9 = file(&env, "d9.parquet", dec(9, 100));
    let d18 = file(&env, "d18.parquet", dec(18, 100));
    let d30 = file(&env, "d30.parquet", dec(30, 100));
    let text = file(&env, "x.parquet", Arc::new(StringArray::from(vec!["a"])));
    let bin = file(
        &env,
        "b.parquet",
        Arc::new(BinaryArray::from_vec(vec![b"a"])),
    );
    let ok = |f, t| reads(&env, f, t);

    // A date as its day number (low bits for tinyint) and as double; a day number as a date.
    assert!(ok(&date, D::Int8).unwrap().contains("86"));
    assert!(ok(&date, D::Int16).unwrap().contains("18262"));
    assert!(ok(&date, D::Int64).unwrap().contains("18262"));
    assert!(ok(&date, D::Float64).unwrap().contains("18262.0"));
    assert!(ok(&int, D::Date32).unwrap().contains("1970-01-02"));
    assert!(ok(&small, D::Date32).is_some() && ok(&tiny, D::Date32).is_some());
    // Timestamp without zone as bigint; with the zone label it stays a mismatch.
    assert!(ok(&ntz, D::Int64).unwrap().contains("1577836800000000"));
    // A decimal as its stored integer, by the physical type of the column.
    for (t, shown) in [
        (D::Int8, "100"),
        (D::Int16, "100"),
        (D::Int32, "100"),
        (D::Int64, "100"),
        (D::Float64, "100.0"),
        (D::Date32, "1970-04-11"),
        (D::Interval(IntervalUnit::YearMonth), "100"),
    ] {
        assert!(
            ok(&d9, t.clone()).unwrap().contains(shown),
            "decimal(9,2) as {t}"
        );
    }
    let day = D::Duration(TimeUnit::Microsecond);
    assert!(ok(&d18, D::Int64).unwrap().contains("100"));
    assert!(ok(&d18, day.clone()).unwrap().contains("100"));
    assert!(ok(&d18, D::Int32).is_none() && ok(&d18, D::Float64).is_none());
    assert!(ok(&d9, D::Binary).is_none() && ok(&d9, day.clone()).is_none());
    // A byte-stored decimal reads only as binary: the bytes the file holds.
    assert!(
        ok(&d30, D::Binary)
            .unwrap()
            .contains("[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 100]")
    );
    assert!(ok(&d30, D::Int64).is_none());
    // A date as a month count; a timestamp without zone as a duration.
    assert!(
        ok(&date, D::Interval(IntervalUnit::YearMonth))
            .unwrap()
            .contains("18262")
    );
    assert!(ok(&date, day.clone()).is_none());
    assert!(ok(&ntz, day).unwrap().contains("1577836800000000"));
    // String and binary read as each other.
    assert!(ok(&text, D::Binary).unwrap().contains("97"));
    assert!(ok(&bin, D::Utf8View).unwrap().contains("\"a\""));
    // An integer as a decimal only with the integer digits of its physical type.
    let long = file(&env, "l.parquet", Arc::new(Int64Array::from(vec![1])));
    for (f, digits) in [(&int, 10), (&small, 10), (&tiny, 10), (&long, 20)] {
        assert!(
            ok(f, D::Decimal128(digits + 8, 8)).is_some(),
            "{digits} digits"
        );
        assert!(
            ok(f, D::Decimal128(digits + 8, 9)).is_none(),
            "{digits} digits"
        );
    }
    assert!(ok(&int, D::Decimal128(9, 0)).is_none());
    // Still mismatches.
    assert!(ok(&date, D::Utf8View).is_none() && ok(&int, D::Utf8View).is_none());
    assert!(ok(&d9, D::Decimal128(5, 1)).is_none());
}

/// A `FIXED_LEN_BYTE_ARRAY` decimal of a small precision
/// (`spark.sql.parquet.writeLegacyFormat`): Spark refuses every read but
/// decimal and binary, whatever the precision.
#[test]
fn a_legacy_byte_stored_decimal_is_not_read_as_an_integer() {
    use DataType as D;
    let env = Env::new();
    let schema = parse_message_type(
        "message spark_schema { required group s { required fixed_len_byte_array(4) d (DECIMAL(9,2)); } }",
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer =
        SerializedFileWriter::new(&mut bytes, Arc::new(schema), Arc::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<FixedLenByteArrayType>()
        .write_batch(
            &[FixedLenByteArray::from(100_i32.to_be_bytes().to_vec())],
            None,
            None,
        )
        .unwrap();
    column.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();
    let f = env.put("legacy.parquet", bytes);
    let o = env.options(&[]);
    let read = |t: D| {
        let child = Fields::from(vec![Field::new("d", t, true)]);
        let schema = Arc::new(Schema::new(vec![Field::new("s", D::Struct(child), true)]));
        env.scan(&f, &ScanRequest::all(schema), &o)
            .ok()
            .map(|b| shown(&b))
    };
    for t in [D::Int32, D::Int64, D::Float64, D::Date32] {
        assert!(read(t.clone()).is_none(), "legacy decimal(9,2) as {t}");
    }
    assert!(read(D::Decimal128(18, 2)).is_some());
    assert!(read(D::Binary).unwrap().contains("[0, 0, 0, 100]"));
}

/// A byte-stored decimal read as `binary` is the stored bytes (a Spark 4.2.0
/// run): a `FIXED_LEN_BYTE_ARRAY` keeps its width, wider than the precision
/// needs or not, and a minimal `BYTE_ARRAY` stays minimal.
#[test]
fn a_byte_stored_decimal_reads_as_its_stored_binary() {
    use parquet::data_type::{ByteArray, ByteArrayType};
    let env = Env::new();
    let schema = parse_message_type(
        "message spark_schema { required fixed_len_byte_array(8) f (DECIMAL(9,2)); \
         required binary b (DECIMAL(9,2)); }",
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer =
        SerializedFileWriter::new(&mut bytes, Arc::new(schema), Arc::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let values = [100_i64, -100, 0, 128, -129];
    let mut column = group.next_column().unwrap().unwrap();
    let fixed: Vec<_> = values
        .iter()
        .map(|v| FixedLenByteArray::from(v.to_be_bytes().to_vec()))
        .collect();
    column
        .typed::<FixedLenByteArrayType>()
        .write_batch(&fixed, None, None)
        .unwrap();
    column.close().unwrap();
    let minimal: [&[u8]; 5] = [&[0x64], &[0x9c], &[0], &[0, 0x80], &[0xff, 0x7f]];
    let mut column = group.next_column().unwrap().unwrap();
    let variable: Vec<_> = minimal
        .iter()
        .map(|v| ByteArray::from(v.to_vec()))
        .collect();
    column
        .typed::<ByteArrayType>()
        .write_batch(&variable, None, None)
        .unwrap();
    column.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();
    let f = env.put("decimal.parquet", bytes);
    let schema = Arc::new(Schema::new(vec![
        Field::new("f", DataType::Binary, true),
        Field::new("b", DataType::Binary, true),
    ]));
    let batches = env
        .scan(&f, &ScanRequest::all(schema), &env.options(&[]))
        .unwrap();
    let column = |i: usize| -> Vec<Vec<u8>> {
        batches
            .iter()
            .flat_map(|batch| batch.column(i).as_binary::<i32>().iter())
            .map(|v| v.unwrap().to_vec())
            .collect()
    };
    assert_eq!(column(0), values.map(|v| v.to_be_bytes().to_vec()));
    assert_eq!(column(1), minimal.map(<[u8]>::to_vec));
}

/// The Parquet rules do not widen what other formats accept.
#[test]
fn another_format_keeps_the_shared_widenings() {
    use DataType as D;
    let one = |t: D| Arc::new(Schema::new(vec![Field::new("c", t, true)]));
    let maps = |file: D, table: D| {
        crate::SchemaMapper::new(&ScanRequest::all(one(table)), one(file), "x").is_ok()
    };
    assert!(maps(D::Int32, D::Int64));
    assert!(!maps(D::Date32, D::Int64) && !maps(D::Decimal128(9, 2), D::Int32));
    assert!(!maps(D::Utf8, D::Binary));
}
