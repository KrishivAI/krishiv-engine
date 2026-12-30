// SPDX-License-Identifier: Apache-2.0
//! Pickled rows to `RowValue` bytes and back: each column type, the values that become NULL, and the refusals.

use arrow_array::RecordBatch;
use krishiv_types::{ArrayType, DecimalType, MapType, StructField};

use super::*;

fn schema(types: impl IntoIterator<Item = DataType>) -> StructType {
    StructType::new(
        types
            .into_iter()
            .enumerate()
            .map(|(i, t)| StructField::new(format!("c{i}"), t, true)),
    )
}

fn codec(types: impl IntoIterator<Item = DataType>) -> RowCodec {
    RowCodec::new(&schema(types), true).unwrap()
}

fn decimal_type(precision: u8, scale: u8) -> DataType {
    DataType::Decimal(DecimalType::try_new(u32::from(precision), u32::from(scale)).unwrap())
}

/// The pickle of a tuple of the values `fill` writes.
fn row(fill: impl FnOnce(&mut Writer)) -> Vec<u8> {
    let mut out = Writer::new();
    out.mark();
    fill(&mut out);
    out.tuple();
    out.finish()
}

/// The one-column value as Arrow prints it; "NULL" for a NULL.
fn cell(ty: DataType, fill: impl FnOnce(&mut Writer)) -> Result<String, KrishivError> {
    let codec = codec([ty]);
    let pickled = row(fill);
    // Through the stored form too, so what is stored is what was read.
    let stored = codec.decode(&[&pickled])?;
    Ok(shown(&codec, &pickled, &stored[0]))
}

/// The stored form of `pickled` as Arrow prints it, after a check that it holds what was read.
fn shown(codec: &RowCodec, pickled: &[u8], stored: &[u8]) -> String {
    let columns = decode_rows(codec.fields(), &[stored]).unwrap();
    let read = codec.arrays(&[pickled]).unwrap();
    assert_eq!(columns[0].as_ref(), read[0].as_ref());
    if columns[0].is_null(0) {
        return "NULL".to_owned();
    }
    arrow_cast::display::array_value_to_string(&columns[0], 0).unwrap()
}

fn refused(ty: DataType, fill: impl FnOnce(&mut Writer)) -> String {
    cell(ty, fill).unwrap_err().to_string()
}

#[test]
fn integers_wrap_and_other_types_are_null() {
    assert_eq!(cell(DataType::Byte, |w| w.int(300)).unwrap(), "44");
    assert_eq!(cell(DataType::Short, |w| w.int(32_768)).unwrap(), "-32768");
    assert_eq!(
        cell(DataType::Integer, |w| w.int((1 << 32) | 7)).unwrap(),
        "7"
    );
    assert_eq!(
        cell(DataType::Long, |w| w.int(i64::MIN)).unwrap(),
        "-9223372036854775808"
    );
    assert_eq!(cell(DataType::Long, |w| w.float(1.0)).unwrap(), "NULL");
    assert_eq!(cell(DataType::Long, |w| w.bool(true)).unwrap(), "NULL");
    assert_eq!(cell(DataType::Boolean, |w| w.int(1)).unwrap(), "NULL");
    assert_eq!(cell(DataType::Boolean, |w| w.bool(true)).unwrap(), "true");
    assert_eq!(cell(DataType::Double, |w| w.int(1)).unwrap(), "NULL");
    assert_eq!(cell(DataType::Double, |w| w.float(1.5)).unwrap(), "1.5");
    assert_eq!(cell(DataType::Float, |w| w.float(0.25)).unwrap(), "0.25");
}

#[test]
fn dates_and_times_are_numbers() {
    assert_eq!(cell(DataType::Date, |w| w.int(1)).unwrap(), "1970-01-02");
    assert_eq!(cell(DataType::Date, |w| w.int(1 << 40)).unwrap(), "NULL");
    let codec = codec([DataType::Timestamp, DataType::TimestampNtz]);
    let pickled = row(|w| {
        w.int(1_500_000);
        w.int(-1);
    });
    let columns = codec.arrays(&[&pickled]).unwrap();
    assert_eq!(
        columns[0]
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        1_500_000
    );
    assert_eq!(
        columns[1]
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        -1
    );
}

#[test]
fn decimals_round_half_up_and_do_not_overflow() {
    let read = |text: &str, p, s| cell(decimal_type(p, s), |w| w.decimal(text).unwrap());
    assert_eq!(read("1.005", 10, 2).unwrap(), "1.01");
    assert_eq!(read("-1.005", 10, 2).unwrap(), "-1.01");
    assert_eq!(read("1E+3", 10, 2).unwrap(), "1000.00");
    assert_eq!(
        read("12345678901234567890.5", 38, 1).unwrap(),
        "12345678901234567890.5"
    );
    assert_eq!(read("NaN", 10, 2).unwrap(), "NULL");
    assert_eq!(read("Infinity", 10, 2).unwrap(), "NULL");
    let error = read("1000", 4, 2).unwrap_err().to_string();
    assert!(
        error.contains("NUMERIC_VALUE_OUT_OF_RANGE") && error.contains("1000"),
        "{error}"
    );
    assert_eq!(cell(decimal_type(10, 2), |w| w.int(1)).unwrap(), "NULL");
}

#[test]
fn text_takes_numbers_and_refuses_containers() {
    assert_eq!(
        cell(DataType::String, |w| w.str("é").unwrap()).unwrap(),
        "é"
    );
    assert_eq!(cell(DataType::String, |w| w.bool(true)).unwrap(), "true");
    assert_eq!(cell(DataType::String, |w| w.int(-5)).unwrap(), "-5");
    assert_eq!(cell(DataType::String, |w| w.float(1e10)).unwrap(), "1.0E10");
    assert_eq!(
        cell(DataType::String, |w| w.decimal("1.50").unwrap()).unwrap(),
        "1.50"
    );
    assert_eq!(cell(DataType::String, Writer::none).unwrap(), "NULL");
    let error = refused(DataType::String, Writer::list);
    assert!(
        error.contains("a list as a Python state value of STRING type"),
        "{error}"
    );
    let error = refused(DataType::String, |w| w.bytes(b"x").unwrap());
    assert!(
        error.contains("bytes as a Python state value of STRING type"),
        "{error}"
    );
}

#[test]
fn binary_takes_bytes_and_text() {
    assert_eq!(
        cell(DataType::Binary, |w| w.bytes(&[1, 255]).unwrap()).unwrap(),
        "01ff"
    );
    assert_eq!(
        cell(DataType::Binary, |w| w.bytearray(&[2]).unwrap()).unwrap(),
        "02"
    );
    assert_eq!(
        cell(DataType::Binary, |w| w.str("a").unwrap()).unwrap(),
        "61"
    );
    assert_eq!(cell(DataType::Binary, |w| w.int(1)).unwrap(), "NULL");
}

fn long_list(out: &mut Writer, values: &[Option<i64>]) {
    out.list();
    out.mark();
    for v in values {
        match v {
            Some(v) => out.int(*v),
            None => out.none(),
        }
    }
    out.append();
}

#[test]
fn arrays_take_lists_and_tuples() {
    let array = || DataType::Array(Arc::new(ArrayType::new(DataType::Long, true)));
    assert_eq!(
        cell(array(), |w| long_list(w, &[Some(1), None, Some(3)])).unwrap(),
        "[1, , 3]"
    );
    assert_eq!(cell(array(), Writer::list).unwrap(), "[]");
    assert_eq!(cell(array(), |w| w.int(1)).unwrap(), "NULL");
    let tuple = cell(array(), |w| {
        w.mark();
        w.int(4);
        w.tuple();
    });
    assert_eq!(tuple.unwrap(), "[4]");
    let error = refused(array(), |w| w.bytes(b"x").unwrap());
    assert!(
        error.contains("bytes as a Python state value of ARRAY type"),
        "{error}"
    );
}

#[test]
fn maps_keep_the_order_of_the_dict() {
    let map = || {
        DataType::Map(Arc::new(MapType::new(
            DataType::String,
            DataType::Long,
            true,
        )))
    };
    let two = cell(map(), |w| {
        w.dict();
        w.mark();
        w.str("b").unwrap();
        w.int(2);
        w.str("a").unwrap();
        w.none();
        w.set_items();
    });
    assert_eq!(two.unwrap(), "{b: 2, a: }");
    assert_eq!(cell(map(), Writer::dict).unwrap(), "{}");
    assert_eq!(cell(map(), Writer::list).unwrap(), "NULL");
    let error = refused(map(), |w| {
        w.dict();
        w.mark();
        w.none();
        w.int(2);
        w.set_items();
    });
    assert!(error.contains("NULL_MAP_KEY"), "{error}");
}

#[test]
fn structs_take_tuples_of_their_width() {
    let pair = || DataType::Struct(schema([DataType::Long, DataType::String]));
    let whole = cell(pair(), |w| {
        w.mark();
        w.int(1);
        w.str("x").unwrap();
        w.tuple();
    });
    assert_eq!(whole.unwrap(), "{c0: 1, c1: x}");
    assert_eq!(cell(pair(), Writer::list).unwrap(), "NULL");
    let error = refused(pair(), |w| {
        w.mark();
        w.int(1);
        w.tuple();
    });
    assert!(error.contains("STRUCT_ARRAY_LENGTH_MISMATCH"), "{error}");
}

#[test]
fn the_row_itself_must_be_a_tuple_of_the_schemas_width() {
    let codec = codec([DataType::Long]);
    let mut list = Writer::new();
    list.list();
    let error = codec.arrays(&[&list.finish()]).unwrap_err().to_string();
    assert!(error.contains("the value is not a tuple"), "{error}");
    let error = codec.arrays(&[&row(|_| ())]).unwrap_err().to_string();
    assert!(error.contains("STRUCT_ARRAY_LENGTH_MISMATCH"), "{error}");
}

#[test]
fn unlike_pickles_of_equal_rows_store_the_same_bytes() {
    let codec = codec([DataType::String, DataType::String]);
    let plain = row(|w| {
        w.str("k").unwrap();
        w.str("k").unwrap();
    });
    let shared = row(|w| {
        w.str("k").unwrap();
        let id = w.remember();
        w.recall(id);
    });
    assert_ne!(plain, shared);
    let stored = codec.decode(&[&plain, &shared]).unwrap();
    assert_eq!(stored[0], stored[1]);
}

/// Each level names the one below it 100 times: a few kilobytes that stand for 100^5 values.
#[test]
fn a_small_pickle_of_a_huge_value_is_refused() {
    let mut ty = DataType::Long;
    for _ in 0..5 {
        ty = DataType::Array(Arc::new(ArrayType::new(ty, true)));
    }
    let codec = codec([ty]);
    let mut out = Writer::new();
    long_list(&mut out, &[Some(1); 100]);
    let mut below = out.remember();
    out.pop();
    for _ in 0..4 {
        out.list();
        out.mark();
        for _ in 0..100 {
            out.recall(below);
        }
        out.append();
        below = out.remember();
        out.pop();
    }
    // The lists are in the memo only: a value left on the stack would be refused before the cells
    // are counted.
    out.mark();
    out.recall(below);
    out.tuple();
    let pickled = out.finish();
    assert!(pickled.len() < 4096, "{}", pickled.len());
    let error = codec.arrays(&[&pickled]).unwrap_err().to_string();
    assert!(error.contains("16777216 cells"), "{error}");
}

/// One string of 1 MiB, named 300 times: far fewer cells than the limit, but 300 MiB of copies.
#[test]
fn a_small_pickle_of_many_copies_of_a_string_is_refused() {
    let strings = DataType::Array(Arc::new(ArrayType::new(DataType::String, true)));
    let codec = codec([strings]);
    let pickled = |copies: usize| {
        let mut out = Writer::new();
        out.str(&"x".repeat(1 << 20)).unwrap();
        let text = out.remember();
        out.pop();
        out.mark();
        out.list();
        out.mark();
        for _ in 0..copies {
            out.recall(text);
        }
        out.append();
        out.tuple();
        out.finish()
    };
    let error = codec.arrays(&[&pickled(300)]).unwrap_err().to_string();
    assert!(error.contains("268435456 bytes"), "{error}");
    codec.arrays(&[&pickled(2)]).unwrap();
}

#[test]
fn types_without_a_state_form_are_refused_at_open() {
    let error = RowCodec::new(&schema([DataType::CalendarInterval]), true)
        .unwrap_err()
        .to_string();
    assert!(error.contains("Python state of type"), "{error}");
}

/// Every column kind once: what `encode` writes, so a change of its bytes is seen. PySpark 4.2.0 reads it as the row
/// in the comment of `ENCODED`.
fn sample() -> (RowCodec, Vec<u8>) {
    let inner = DataType::Struct(schema([DataType::Long, DataType::String]));
    let types = [
        DataType::Long,
        DataType::String,
        DataType::Double,
        decimal_type(10, 2),
        DataType::Date,
        DataType::Binary,
        DataType::Array(Arc::new(ArrayType::new(inner, true))),
        DataType::Map(Arc::new(MapType::new(
            DataType::String,
            DataType::Integer,
            true,
        ))),
        DataType::Boolean,
    ];
    let pickled = row(|w| {
        w.int(1 << 40);
        w.str("é").unwrap();
        w.float(1.5);
        w.decimal("12.30").unwrap();
        w.int(19_000);
        w.bytes(&[0, 255]).unwrap();
        w.list();
        w.mark();
        for i in 0..2 {
            w.mark();
            w.int(i);
            w.str("x").unwrap();
            w.tuple();
        }
        w.append();
        w.dict();
        w.mark();
        w.str("k").unwrap();
        w.none();
        w.set_items();
        w.none();
    });
    (codec(types), pickled)
}

#[test]
fn encode_names_each_converter_once() {
    let (codec, pickled) = sample();
    let stored = codec.decode(&[&pickled]).unwrap();
    let written = codec.encode(&[&stored[0]]).unwrap();
    let text = String::from_utf8_lossy(&written[0]);
    assert_eq!(
        text.matches("_create_row_inbound_converter").count(),
        2,
        "{text}"
    );
    if let Some(path) = std::env::var_os("KRISHIV_STATE_PICKLE_OUT") {
        std::fs::write(path, &written[0]).unwrap();
    }
}

#[test]
fn columns_match_the_declared_fields() {
    let (codec, pickled) = sample();
    let columns = codec.arrays(&[&pickled, &pickled]).unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(codec.fields().clone()));
    assert_eq!(RecordBatch::try_new(schema, columns).unwrap().num_rows(), 2);
}
