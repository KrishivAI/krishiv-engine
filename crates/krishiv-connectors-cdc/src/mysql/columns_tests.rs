// SPDX-License-Identifier: Apache-2.0
//! Tests of a table map's columns and their values.

use bytes::Bytes;

use super::*;
use crate::mysql::event::Event;
use crate::mysql::event::written::{event, field, names, table};

fn map(types: &[u8], settings: &[u8], optional: &[Vec<u8>]) -> TableMap {
    let body = table(7, "shop", "t", types, settings, &optional.concat());
    match crate::mysql::event::inner(&event(19, 0, 0, &body, false).into()) {
        Ok((_, Event::Table(map))) => map,
        other => panic!("{other:?}"),
    }
}

/// The only column of a table, after the check that its value takes all of `data`.
fn read(kind: &Kind, data: &[u8]) -> Result<Value, BadValue> {
    let mut data = Cursor::new(Bytes::copy_from_slice(data));
    let value = kind.read(&mut data)?;
    assert!(data.is_empty(), "{kind:?} left bytes");
    Ok(value)
}

fn one(type_id: u8, settings: &[u8], optional: &[Vec<u8>]) -> Kind {
    let mut optional = optional.to_vec();
    optional.push(names(&["c"]));
    let mut columns = columns(&map(&[type_id], settings, &optional)).expect("one column");
    assert_eq!(columns.len(), 1);
    columns.remove(0).kind
}

fn text(value: &str) -> Value {
    Value::Text(value.to_owned())
}

#[test]
fn a_key_a_sign_and_a_character_set_each_reach_their_own_column() {
    let map = map(
        &[3, 15, 8, 15],
        &[80, 0, 80, 0],
        &[
            // Of the two numbers the second has no sign.
            field(1, &[0b0100_0000]),
            // utf8mb4, but the second text is binary.
            field(2, &[45, 1, 63]),
            names(&["id", "name", "big", "raw"]),
            field(8, &[0]),
        ],
    );
    let columns = columns(&map).expect("columns");
    let names: Vec<_> = columns.iter().map(|c| (c.name.as_str(), c.key)).collect();
    assert_eq!(
        names,
        [
            ("id", true),
            ("name", false),
            ("big", false),
            ("raw", false)
        ]
    );
    let types: Vec<_> = columns.iter().map(|c| c.kind.data_type()).collect();
    assert_eq!(types[0], DataType::Integer);
    assert_eq!(types[1], DataType::String);
    assert_eq!(
        types[2],
        DataType::Decimal(DecimalType::try_new(20, 0).expect("fits"))
    );
    assert_eq!(types[3], DataType::Binary);
}

#[test]
fn integers_keep_their_sign_and_an_unsigned_one_its_range() {
    let signed = [field(1, &[0])];
    let unsigned = [field(1, &[0x80])];
    for (type_id, data, negative, positive) in [
        (1, &[0xff][..], -1_i128, 255_i128),
        (2, &[0xfe, 0xff], -2, 65_534),
        (9, &[0xfd, 0xff, 0xff], -3, 16_777_213),
        (3, &[0xfc, 0xff, 0xff, 0xff], -4, 4_294_967_292),
        (8, &[0xff; 8], -1, 18_446_744_073_709_551_615),
    ] {
        assert_eq!(
            read(&one(type_id, &[], &signed), data),
            Ok(Value::Number(negative)),
            "type {type_id}"
        );
        assert_eq!(
            read(&one(type_id, &[], &unsigned), data),
            Ok(Value::Number(positive)),
            "type {type_id}"
        );
    }
}

#[test]
fn a_decimal_is_read_with_its_sign_and_scale() {
    let kind = one(246, &[10, 4], &[field(1, &[0])]);
    // 1234.5678 and its negative: four digits before the point in two bytes... six digits take three.
    let positive = [0x80, 0x04, 0xd2, 0x16, 0x2e];
    let negative = positive.map(|byte: u8| !byte);
    assert_eq!(read(&kind, &positive), Ok(Value::Number(12_345_678)));
    assert_eq!(read(&kind, &negative), Ok(Value::Number(-12_345_678)));
    assert_eq!(read(&kind, &positive[..4]), Err(BadValue::Short));
}

#[test]
fn dates_and_times_are_days_and_microseconds_and_a_zero_date_is_refused() {
    let date = one(10, &[], &[]);
    // 2026-12-25: day + month * 32 + year * 512.
    let packed = (25_u32 | (12 << 5) | (2026 << 9)).to_le_bytes();
    assert_eq!(read(&date, &packed[..3]), Ok(Value::Number(20_812)));
    assert_eq!(read(&date, &[0, 0, 0]), Err(BadValue::Invalid));

    let datetime = one(18, &[3], &[]);
    let day = (u64::from(2026_u32 * 13 + 12) << 5) | 25;
    let packed = 0x80_0000_0000 | (day << 17) | (13 << 12) | (14 << 6) | 15;
    let mut data = packed.to_be_bytes()[3..].to_vec();
    data.extend(1230_u16.to_be_bytes());
    let expected = (20_812 * 86_400 + 13 * 3_600 + 14 * 60 + 15) * 1_000_000 + 123_000;
    assert_eq!(read(&datetime, &data), Ok(Value::Number(expected)));

    let timestamp = one(17, &[0], &[]);
    assert_eq!(
        read(&timestamp, &1_766_000_000_u32.to_be_bytes()),
        Ok(Value::Number(1_766_000_000_000_000))
    );
    // `0000-00-00 00:00:00` is stored as zero.
    assert_eq!(read(&timestamp, &[0; 4]), Err(BadValue::Invalid));
}

#[test]
fn text_is_read_in_its_character_set() {
    let utf8 = one(15, &[80, 0], &[field(2, &[45])]);
    assert_eq!(read(&utf8, b"\x03\xe2\x82\xac"), Ok(text("€")));
    assert_eq!(read(&utf8, b"\x01\xff"), Err(BadValue::Invalid));
    assert_eq!(read(&utf8, b"\x05abc"), Err(BadValue::Short));
    // MySQL's latin1 is cp1252.
    let latin = one(15, &[80, 0], &[field(2, &[8])]);
    assert_eq!(read(&latin, b"\x02\x80\xe9"), Ok(text("€é")));
    // A longer column has two bytes of length.
    let long = one(15, &[0x2c, 0x01], &[field(2, &[45])]);
    assert_eq!(read(&long, b"\x02\x00ab"), Ok(text("ab")));
}

#[test]
fn an_enum_and_a_set_give_their_names() {
    let values = |code, names: &[&str]| {
        let mut value = vec![u8::try_from(names.len()).expect("few")];
        for name in names {
            value.push(u8::try_from(name.len()).expect("short"));
            value.extend(name.as_bytes());
        }
        field(code, &value)
    };
    let size = one(
        254,
        &[247, 1],
        &[values(6, &["small", "large"]), field(10, &[45])],
    );
    assert_eq!(read(&size, &[2]), Ok(text("large")));
    assert_eq!(read(&size, &[3]), Err(BadValue::Invalid));
    let tags = one(
        254,
        &[248, 1],
        &[values(5, &["a", "b", "c"]), field(10, &[45])],
    );
    assert_eq!(read(&tags, &[0b101]), Ok(text("a,c")));
    assert_eq!(read(&tags, &[0]), Ok(text("")));
}

#[test]
fn a_column_that_cannot_be_read_is_named() {
    let unsupported = map(&[11], &[], &[names(&["c"])]);
    assert_eq!(
        columns(&unsupported),
        Err(BadColumns::Unsupported {
            column: "c".to_owned(),
            type_id: 11
        })
    );
    // gbk
    let charset = map(&[15], &[80, 0], &[field(2, &[28]), names(&["c"])]);
    assert_eq!(
        columns(&charset),
        Err(BadColumns::Charset {
            column: "c".to_owned(),
            collation: 28
        })
    );
    assert_eq!(
        columns(&map(&[3], &[], &[field(1, &[0])])),
        Err(BadColumns::NoNames)
    );
    assert_eq!(
        columns(&map(&[3, 3], &[], &[field(1, &[0]), names(&["c"])])),
        Err(BadColumns::Damaged)
    );
}
