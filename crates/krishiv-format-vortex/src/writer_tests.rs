// SPDX-License-Identifier: Apache-2.0
//! The encoder, over files read back with this crate's own reader.
#![cfg(feature = "vortex")]

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal64Array, Decimal128Array,
    Float64Array, Int8Array, Int32Array, Int64Array, RecordBatch, StringViewArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, IntervalUnit, Schema, SchemaRef};
use krishiv_common::error::ErrorClass;
use krishiv_io::{
    Encoder, FileFormat, FileMetadata, FormatError, FormatOptions, FormatResult, WrittenFile,
};
use krishiv_types::DataType as SparkType;

use crate::VortexFormat;
use crate::reader_tests::Opened;
use crate::tests::batch;
use crate::writer::{Recent, VortexEncoder};

/// A finished file: its bytes, what `finish` returned and the most the
/// encoder held.
struct File {
    bytes: Vec<u8>,
    done: WrittenFile,
    peak: usize,
}

fn encode(schema: &SchemaRef, batches: &[RecordBatch]) -> FormatResult<File> {
    encode_as(schema, batches, false)
}

fn encode_as(schema: &SchemaRef, batches: &[RecordBatch], compact: bool) -> FormatResult<File> {
    let mut e = VortexEncoder::new(schema, compact)?;
    let (mut bytes, mut peak) = (Vec::new(), 0);
    for b in batches {
        e.write(b)?;
        peak = peak.max(e.buffered_bytes());
        if let Some(b) = e.take_bytes() {
            bytes.extend_from_slice(&b);
        }
    }
    let done = Box::new(e).finish()?;
    bytes.extend_from_slice(&done.tail);
    Ok(File { bytes, done, peak })
}

fn read(bytes: Vec<u8>, names: &[&str]) -> RecordBatch {
    let f = Opened::new(bytes);
    f.rows(&f.request(names))
}

fn nullable(columns: &[(&str, ArrayRef)]) -> RecordBatch {
    let columns = columns.iter().map(|(n, a)| (*n, Arc::clone(a), true));
    RecordBatch::try_from_iter_with_nullable(columns).unwrap()
}

#[test]
fn batches_come_back_in_order_with_the_statistics_of_the_reader() {
    let all = batch(100_000);
    let parts: Vec<_> = (0..25).map(|i| all.slice(i * 4_000, 4_000)).collect();
    let file = encode(&all.schema(), &parts).unwrap();
    let opened = Opened::new(file.bytes.clone());
    let stats = opened.meta.statistics();
    assert_eq!(file.done.statistics.rows, stats.rows);
    assert_eq!(file.done.statistics.bytes, stats.bytes);
    let got = opened.rows(&opened.request(&["id", "name"]));
    assert_eq!(got.num_rows(), all.num_rows());
    let ids = got.column(0).as_primitive::<Int64Type>();
    assert!(ids.values().iter().copied().eq(0..100_000));
    let names = got.column(1).as_string_view().iter();
    assert!(names.eq(all.column(1).as_string::<i32>().iter()));
}

#[test]
fn the_engine_types_come_back_as_they_were() {
    let input = nullable(&[
        ("b", Arc::new(BooleanArray::from(vec![Some(true), None]))),
        ("i", Arc::new(Int32Array::from(vec![Some(i32::MIN), None]))),
        ("f", Arc::new(Float64Array::from(vec![Some(-0.0), None]))),
        (
            "small",
            Arc::new(
                Decimal64Array::from(vec![Some(-1), None])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ),
        (
            "wide",
            Arc::new(
                Decimal128Array::from(vec![Some(i128::from(i64::MAX) * 9), None])
                    .with_precision_and_scale(38, 5)
                    .unwrap(),
            ),
        ),
        ("d", Arc::new(Date32Array::from(vec![Some(-719_162), None]))),
        (
            "ts",
            Arc::new(TimestampMicrosecondArray::from(vec![Some(-1), None]).with_timezone("UTC")),
        ),
        (
            "ntz",
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1), None])),
        ),
        ("s", Arc::new(StringViewArray::from(vec![Some("é"), None]))),
        (
            "x",
            Arc::new(BinaryViewArray::from(vec![Some(&b"\0"[..]), None])),
        ),
    ]);
    let schema = input.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let file = encode(&schema, std::slice::from_ref(&input)).unwrap();
    assert_eq!(read(file.bytes, &names).columns(), input.columns());
}

#[test]
fn a_file_without_rows_keeps_its_schema() {
    let none = batch(0);
    let file = encode(&none.schema(), std::slice::from_ref(&none)).unwrap();
    let opened = Opened::new(file.bytes);
    assert_eq!(opened.meta.rows(), 0);
    assert_eq!(opened.meta.schema().fields().len(), 2);
}

/// What `write` compresses is done when it returns: every byte accepted is
/// counted, and running the writer again finds nothing to do.
#[test]
fn between_calls_the_encoder_is_idle_and_accounts_for_its_rows() {
    let rows = batch(200_000);
    let mut e = VortexEncoder::new(&rows.schema(), false).unwrap();
    let mut before = 0;
    for i in 0..10 {
        e.write(&rows.slice(i * 20_000, 20_000)).unwrap();
        let counted = (e.buffered_bytes(), e.written_bytes());
        assert!(counted.0 > 0 && counted.1 >= before, "{counted:?}");
        before = counted.1;
        // No rows, no work.
        e.write(&rows.slice(0, 0)).unwrap();
        assert_eq!((e.buffered_bytes(), e.written_bytes()), counted);
    }
}

/// What `buffered_bytes` adds for the rows in the repartition layouts.
fn allowance(leaves: u64, batches: &[RecordBatch]) -> usize {
    let mut recent = Recent::default();
    for batch in batches {
        let bytes = batch.columns().iter();
        let bytes = bytes.map(|c| c.to_data().get_slice_memory_size().unwrap());
        recent.push(batch.num_rows() as u64, bytes.sum::<usize>() as u64);
    }
    usize::try_from(recent.repartitioned(leaves)).unwrap()
}

/// Wide values after many narrow ones are counted at their own size.
#[test]
fn wide_rows_after_narrow_ones_are_counted() {
    const WIDE: usize = 1000;
    const WIDTH: usize = 16 << 10;
    let column = |values: Vec<String>| {
        let values: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(values));
        RecordBatch::try_from_iter([("s", values)]).unwrap()
    };
    let narrow = column(vec![String::new(); 100_000]);
    let wide = column((0..WIDE).map(|i| format!("{i:0WIDTH$}")).collect());
    let mut e = VortexEncoder::new(&narrow.schema(), false).unwrap();
    e.write(&narrow).unwrap();
    e.write(&wide).unwrap();
    assert!(e.buffered_bytes() >= WIDE * WIDTH, "{}", e.buffered_bytes());
}

/// Vortex keeps the validity of a struct until the file ends.
#[test]
fn struct_validity_is_counted_until_the_file_ends() {
    const ROWS: usize = 1 << 16;
    let child: ArrayRef = Arc::new(Int8Array::from(vec![1; ROWS]));
    let nulls: Vec<bool> = (0..ROWS).map(|i| i % 2 == 0).collect();
    let field = Arc::new(Field::new("i", DataType::Int8, true));
    let s = StructArray::new(vec![field].into(), vec![child], Some(nulls.into()));
    let rows = nullable(&[("s", Arc::new(s))]);
    let mut e = VortexEncoder::new(&rows.schema(), false).unwrap();
    for _ in 0..512 {
        e.write(&rows).unwrap();
    }
    // A bit a row, besides what the layouts and the sink hold.
    let validity = 512 * ROWS / 8;
    assert!(e.buffered_bytes() >= validity, "{}", e.buffered_bytes());
}

/// A nullable struct without a null is kept all the same, an array a batch.
#[test]
fn struct_validity_is_counted_without_nulls() {
    let held = |nullable: bool| {
        let child: ArrayRef = Arc::new(Int8Array::from(vec![1]));
        let field = Arc::new(Field::new("i", DataType::Int8, true));
        let s: ArrayRef = Arc::new(StructArray::new(vec![field].into(), vec![child], None));
        let row = RecordBatch::try_from_iter_with_nullable([("s", s, nullable)]).unwrap();
        let mut e = VortexEncoder::new(&row.schema(), false).unwrap();
        for _ in 0..1000 {
            e.write(&row).unwrap();
        }
        e.buffered_bytes()
    };
    let (with, without) = (held(true), held(false));
    assert!(with >= without + 1000 * 256, "{with} {without}");
}

/// The slices handed to Vortex end at the row blocks of the file, also when a
/// batch starts inside one.
#[test]
fn slices_end_where_row_blocks_end() {
    let of = |in_block, rows| crate::writer::slices(in_block, rows).collect::<Vec<_>>();
    assert_eq!(of(0, 0), []);
    assert_eq!(of(1, 8192), [(0, 8191), (8191, 1)]);
    assert_eq!(of(0, 16_385), [(0, 8192), (8192, 8192), (16_384, 1)]);
    assert_eq!(of(8000, 100), [(0, 100)]);
}

/// Rows too few to leave the first layout are counted all the same.
#[test]
fn rows_still_being_gathered_count_as_held() {
    let rows = batch(100);
    let mut e = VortexEncoder::new(&rows.schema(), false).unwrap();
    e.write(&rows).unwrap();
    let columns = rows.columns().iter();
    let input: usize = columns
        .map(|c| c.to_data().get_slice_memory_size().unwrap())
        .sum();
    assert!(
        e.buffered_bytes() >= input,
        "{} < {input}",
        e.buffered_bytes()
    );
}

/// A column of few values stays in one dictionary, whose values Vortex writes
/// last; everything after them in the file would wait in memory (design note
/// §6a). The other column makes the file large.
#[test]
fn a_dictionary_column_does_not_hold_the_file_in_memory() {
    const ROWS: usize = 65_536;
    const BATCHES: u64 = 64;
    let mut state = 1_u64;
    let mut random = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.cast_signed()
    };
    let batches: Vec<_> = (0..BATCHES)
        .map(|_| {
            let noise: Vec<i64> = (0..ROWS).map(|_| random()).collect();
            let few = (0..ROWS).map(|i| Some(["red", "green", "blue"][i * 7 % 3]));
            nullable(&[
                ("few", Arc::new(few.collect::<StringViewArray>())),
                ("noise", Arc::new(Int64Array::from(noise))),
            ])
        })
        .collect();
    let file = encode(&batches[0].schema(), &batches).unwrap();
    let size = file.bytes.len();
    assert!(size > 30 << 20, "{size}");
    // Less the allowance for the rows Vortex does not count: two columns.
    let held = file.peak - allowance(2, &batches);
    assert!(held < size / 2, "held {held} of {size}");
}

/// A block of booleans at Vortex's default size is eight million rows, and it
/// holds back the other columns until the next one is full.
#[test]
fn boolean_columns_do_not_hold_the_file_in_memory() {
    const ROWS: usize = 262_144;
    const BATCHES: usize = 80;
    let mut state = 1_u64;
    let mut random = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let flags: Vec<bool> = (0..ROWS).map(|_| random() & 1 == 1).collect();
    let noise: Vec<i8> = (0..ROWS)
        .map(|_| random().to_le_bytes()[0].cast_signed())
        .collect();
    let flags: ArrayRef = Arc::new(BooleanArray::from(flags));
    let inner = Field::new("flag", DataType::Boolean, true);
    let nested = StructArray::from(vec![(Arc::new(inner), Arc::clone(&flags))]);
    let rows = nullable(&[
        ("flag", flags),
        ("nested", Arc::new(nested)),
        ("noise", Arc::new(Int8Array::from(noise))),
    ]);
    let batches = vec![rows; BATCHES];
    let file = encode(&batches[0].schema(), &batches).unwrap();
    let size = file.bytes.len();
    assert!(size > 20 << 20, "{size}");
    // The validity of `nested`: 256 bytes for each block of rows written.
    let validity = BATCHES * ROWS.div_ceil(8192) * 256;
    // What the buffers of three columns hold; at the default, 8 MB more.
    let held = file.peak - allowance(3, &batches) - validity;
    assert!(held < 12 << 20, "held {held} of {size}");
}

#[test]
fn types_a_file_would_not_give_back_are_refused_when_the_write_is_planned() {
    let variant = SparkType::Variant.to_arrow_field("v", true);
    let interval = Field::new("v", DataType::Interval(IntervalUnit::MonthDayNano), true);
    let nested = Field::new("v", DataType::Struct(vec![variant.clone()].into()), true);
    let options = FormatOptions::defaults(VortexFormat.options());
    let void = Field::new("v", DataType::Null, true);
    let nested_void = Field::new("v", DataType::Struct(vec![void.clone()].into()), true);
    for field in [variant, interval, nested, void, nested_void] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            field.clone(),
        ]));
        let Err(FormatError::Other(e)) = VortexFormat.check_write(&schema, &options) else {
            panic!("{field:?} is accepted");
        };
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedDataTypeForDatasource
        );
        assert!(e.to_string().contains("`v`"), "{e}");
    }
}

/// Field metadata (a comment) is the table's, not the file's.
#[test]
fn a_comment_does_not_make_a_column_unwritable() {
    let comment = HashMap::from([("comment".to_owned(), "the key".to_owned())]);
    let field = Field::new("id", DataType::Int64, true).with_metadata(comment);
    let schema = Arc::new(Schema::new(vec![field]));
    VortexFormat
        .check_write(&schema, &FormatOptions::defaults(VortexFormat.options()))
        .unwrap();
}

#[test]
fn after_a_failed_write_every_call_repeats_the_error_and_nothing_is_held() {
    let rows = batch(50_000);
    let mut e = VortexEncoder::new(&rows.schema(), false).unwrap();
    e.write(&rows).unwrap();
    // A batch of another shape: the framework never sends one.
    let other = nullable(&[("id", Arc::new(Int64Array::from(vec![1])))]);
    let first = e.write(&other).unwrap_err().to_string();
    assert_eq!(e.write(&rows).unwrap_err().to_string(), first);
    assert!(e.take_bytes().is_none());
    let held = e.buffered_bytes();
    assert!(held < 1 << 20, "{held}");
    assert_eq!(Box::new(e).finish().unwrap_err().to_string(), first);
}

#[test]
fn a_compact_file_is_smaller_and_holds_the_same_rows() {
    const ROWS: i64 = 20_000;
    let text = |i: i64| {
        format!(
            "order {} shipped to customer {}",
            i * 7_919 % 100_003,
            i * 104_729 % 99_991
        )
    };
    let rows = nullable(&[
        ("id", Arc::new(Int64Array::from_iter_values(0..ROWS))),
        (
            "s",
            Arc::new(StringViewArray::from_iter_values((0..ROWS).map(text))),
        ),
    ]);
    let batches = std::slice::from_ref(&rows);
    let plain = encode_as(&rows.schema(), batches, false).unwrap();
    let compact = encode_as(&rows.schema(), batches, true).unwrap();
    assert!(
        compact.bytes.len() < plain.bytes.len(),
        "compact {} bytes, default {}",
        compact.bytes.len(),
        plain.bytes.len()
    );
    let got = read(compact.bytes, &["id", "s"]);
    assert_eq!(got.num_rows(), rows.num_rows());
    let ids = got.column(0).as_primitive::<Int64Type>();
    assert!(ids.values().iter().copied().eq(0..ROWS));
    let got = got.column(1).as_string_view().iter();
    assert!(got.eq(rows.column(1).as_string_view().iter()));
}
