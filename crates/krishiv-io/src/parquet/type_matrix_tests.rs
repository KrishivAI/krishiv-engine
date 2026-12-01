// SPDX-License-Identifier: Apache-2.0
//! The file-type to table-type matrix: Spark's own files read as each type.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, Date32Array, Decimal128Array, Int8Array, Int16Array, Int32Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema};

use super::tests::{Env, write};
use crate::ScanRequest;
use parquet::file::properties::WriterProperties;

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
    // A decimal as its unscaled digits, by the width of the physical column.
    for t in [D::Int8, D::Int16, D::Int32, D::Int64, D::Float64, D::Date32] {
        assert!(ok(&d9, t.clone()).is_some(), "decimal(9,2) as {t}");
    }
    assert!(ok(&d18, D::Int64).is_some());
    assert!(ok(&d18, D::Int32).is_none() && ok(&d18, D::Float64).is_none());
    assert!(ok(&d30, D::Binary).is_some() && ok(&d30, D::Int64).is_none());
    // String and binary read as each other.
    assert!(ok(&text, D::Binary).unwrap().contains("97"));
    assert!(ok(&bin, D::Utf8View).unwrap().contains("\"a\""));
    // An integer as a decimal only past the physical carrier's precision.
    for (f, name) in [(&int, "int"), (&small, "smallint"), (&tiny, "tinyint")] {
        assert!(
            ok(f, D::Decimal128(9, 2)).is_none(),
            "{name} as decimal(9,2)"
        );
        assert!(
            ok(f, D::Decimal128(5, 1)).is_none(),
            "{name} as decimal(5,1)"
        );
        assert!(
            ok(f, D::Decimal128(18, 2)).is_some(),
            "{name} as decimal(18,2)"
        );
        assert!(
            ok(f, D::Decimal128(30, 2)).is_some(),
            "{name} as decimal(30,2)"
        );
    }
    // Still mismatches.
    assert!(ok(&date, D::Utf8View).is_none() && ok(&int, D::Utf8View).is_none());
    assert!(ok(&d9, D::Decimal128(5, 1)).is_none());
}
