// SPDX-License-Identifier: Apache-2.0
//! Files an earlier or the current build wrote, one pair per written edition
//! (ADR 0088): every type the writer takes, over values that make the
//! compressor pick many encodings.
#![cfg(feature = "vortex")]

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, MapBuilder, StringBuilder};
use arrow_array::types::Int64Type;
use arrow_array::{
    ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal64Array, Decimal128Array,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, ListArray,
    RecordBatch, StringViewArray, StructArray, TimestampMicrosecondArray,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field};

use crate::reader_tests::Opened;
use crate::session::WRITTEN_EDITION;
use crate::writer::VortexEncoder;

const ROWS: i64 = 4_096;

fn fixture(edition: &str, kind: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/vortex-krishiv")
        .join(format!("{edition}-{kind}.vortex"))
}

/// A value that looks random and is the same every time.
fn noise(i: i64) -> i64 {
    let mut x = i.wrapping_mul(0x2545_F491_4F6C_DD1D).wrapping_add(1);
    x ^= x << 13;
    x ^= x >> 7;
    x ^ (x << 17)
}

fn column<T>(value: impl Fn(i64) -> Option<T>) -> Vec<Option<T>> {
    (0..ROWS).map(value).collect()
}

fn some<T>(i: i64, v: T) -> Option<T> {
    (i % 11 != 5).then_some(v)
}

fn every_type() -> RecordBatch {
    let int = |v: i64| i32::try_from(v).unwrap();
    let text = |i: i64| format!("order {} of customer {}", noise(i) % 100_003, i % 97);
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    for i in 0..ROWS {
        for k in 0..i % 3 {
            map.keys().append_value(format!("k{k}"));
            map.values().append_option(some(i, int(i + k)));
        }
        map.append(i % 13 != 2).unwrap();
    }
    let lists = (0..ROWS).map(|i| some(i, (0..i % 4).map(move |k| some(k + i, i * 10 + k))));
    let inner: ArrayRef = Arc::new(Int64Array::from(column(|i| some(i, i / 100))));
    let nested = StructArray::from(vec![(
        Arc::new(Field::new("a", DataType::Int64, true)),
        inner,
    )]);
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("sequence", Arc::new(Int64Array::from_iter_values(0..ROWS))),
        ("constant", Arc::new(Int64Array::from(column(|_| Some(7))))),
        ("nulls", Arc::new(Int64Array::from(column(|_| None)))),
        (
            "sparse",
            Arc::new(Int64Array::from(column(|i| (i % 500 == 0).then_some(i)))),
        ),
        (
            "runs",
            Arc::new(Int32Array::from(column(|i| some(i, int(i / 300))))),
        ),
        (
            "noise",
            Arc::new(Int64Array::from(column(|i| some(i, noise(i))))),
        ),
        (
            "byte",
            Arc::new(Int8Array::from(column(|i| {
                some(i, i8::try_from(i % 100).unwrap())
            }))),
        ),
        (
            "short",
            Arc::new(Int16Array::from(column(|i| {
                some(i, i16::try_from(i % 1_000 - 500).unwrap())
            }))),
        ),
        (
            "flag",
            Arc::new(BooleanArray::from(column(|i| some(i, noise(i) % 2 == 0)))),
        ),
        (
            "float",
            Arc::new(Float32Array::from(column(|i| {
                some(i, (i % 1_000) as f32 / 8.0)
            }))),
        ),
        (
            "price",
            Arc::new(Float64Array::from(column(|i| {
                some(i, (noise(i) % 100_000) as f64 / 100.0)
            }))),
        ),
        (
            "double",
            Arc::new(Float64Array::from(column(|i| {
                some(i, f64::from_bits(noise(i).cast_unsigned() >> 2))
            }))),
        ),
        (
            "small",
            Arc::new(
                Decimal64Array::from(column(|i| some(i, noise(i) % 1_000_000)))
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ),
        (
            "wide",
            Arc::new(
                Decimal128Array::from(column(|i| some(i, i128::from(noise(i)) * 1_000_003)))
                    .with_precision_and_scale(38, 5)
                    .unwrap(),
            ),
        ),
        (
            "date",
            Arc::new(Date32Array::from(column(|i| {
                some(i, int(i % 40_000 - 20_000))
            }))),
        ),
        (
            "ts",
            Arc::new(
                TimestampMicrosecondArray::from(column(|i| some(i, i * 1_000_000)))
                    .with_timezone("UTC"),
            ),
        ),
        (
            "ntz",
            Arc::new(TimestampMicrosecondArray::from(column(|i| {
                some(i, noise(i) % 1_000_000_000_000)
            }))),
        ),
        (
            "text",
            Arc::new(
                column(|i| some(i, text(i)))
                    .into_iter()
                    .collect::<StringViewArray>(),
            ),
        ),
        (
            "few",
            Arc::new(
                (0..ROWS)
                    .map(|i| some(i, ["red", "green", "blue"][usize::try_from(i % 3).unwrap()]))
                    .collect::<StringViewArray>(),
            ),
        ),
        (
            "binary",
            Arc::new(
                (0..ROWS)
                    .map(|i| some(i, noise(i).to_le_bytes()))
                    .collect::<BinaryViewArray>(),
            ),
        ),
        ("struct", Arc::new(nested)),
        (
            "list",
            Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(lists)),
        ),
        ("map", Arc::new(map.finish())),
    ];
    let columns = columns.into_iter().map(|(n, a)| (n, a, true));
    RecordBatch::try_from_iter_with_nullable(columns).unwrap()
}

fn encode(rows: &RecordBatch, compact: bool) -> Vec<u8> {
    let mut e = VortexEncoder::new(&rows.schema(), compact).unwrap();
    let mut bytes = Vec::new();
    krishiv_io::Encoder::write(&mut e, rows).unwrap();
    if let Some(b) = krishiv_io::Encoder::take_bytes(&mut e) {
        bytes.extend_from_slice(&b);
    }
    let done = krishiv_io::Encoder::finish(Box::new(e)).unwrap();
    bytes.extend_from_slice(&done.tail);
    bytes
}

fn check(bytes: Vec<u8>, what: &str) {
    let expected = every_type();
    let file = Opened::new(bytes);
    let schema = expected.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let got = file.rows(&file.request(&names));
    for (name, (got, expected)) in names
        .iter()
        .zip(got.columns().iter().zip(expected.columns()))
    {
        // The names inside a list or a map are the reader's.
        let got = cast(got, expected.data_type()).unwrap();
        assert_eq!(&got, expected, "{what}: column {name}");
    }
}

/// Every file of an edition we ever wrote reads back.
#[test]
fn files_of_every_written_edition_read() {
    for edition in ["core2026.08.3", "core2026.08.2"] {
        for kind in ["plain", "compact"] {
            let bytes = std::fs::read(fixture(edition, kind)).unwrap();
            check(bytes, &format!("{edition} {kind}"));
        }
    }
}

/// Run once for a new written edition:
/// `cargo nextest run -p krishiv-format-vortex --features vortex --run-ignored only write_the_fixtures`.
#[test]
#[ignore = "writes the fixtures of the current edition"]
fn write_the_fixtures() {
    for (kind, compact) in [("plain", false), ("compact", true)] {
        let path = fixture(&WRITTEN_EDITION.to_string(), kind);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, encode(&every_type(), compact)).unwrap();
    }
}
