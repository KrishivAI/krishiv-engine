// SPDX-License-Identifier: Apache-2.0

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Int16Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef};
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};

use super::Column;
use crate::binary::ValueError;
use crate::clock::{Clock, SparkLine};
use crate::types::Decoder;

fn utc() -> ZoneRef {
    resolve_zone("UTC").unwrap()
}

/// The column holding `fields`, read by a Spark 4 JVM in UTC.
fn read(decoder: Decoder, ntz: bool, fields: &[Option<&[u8]>]) -> Result<ArrayRef, ValueError> {
    let zone = utc();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut column = Column::new(decoder, ntz)?;
    for field in fields {
        column.append(*field, &clock)?;
    }
    Ok(column.finish())
}

const DECODERS: [Decoder; 21] = [
    Decoder::Bool,
    Decoder::OneBit,
    Decoder::Int2,
    Decoder::Int4,
    Decoder::Int8,
    Decoder::Oid,
    Decoder::ElementOid,
    Decoder::Float4,
    Decoder::Float8,
    Decoder::Numeric {
        precision: 10,
        scale: 2,
    },
    Decoder::Text,
    Decoder::Jsonb,
    Decoder::Uuid,
    Decoder::Bytes,
    Decoder::Bits,
    Decoder::Date,
    Decoder::Timestamp,
    Decoder::TimestampTz,
    Decoder::Time,
    Decoder::TimeTz,
    Decoder::ServerText,
];

#[test]
fn every_column_has_its_declared_type_and_takes_null() {
    for ntz in [false, true] {
        for decoder in DECODERS {
            let array = read(decoder, ntz, &[None, None]).unwrap();
            assert_eq!(array.data_type(), &decoder.arrow_type(ntz), "{decoder:?}");
            assert_eq!(array.null_count(), 2, "{decoder:?}");
        }
    }
}

#[test]
fn numbers_are_big_endian() {
    let array = read(Decoder::Int2, false, &[Some(&[0xff, 0xfe]), None]).unwrap();
    assert_eq!(array.as_primitive::<Int16Type>().value(0), -2);
    assert!(array.is_null(1));
    let array = read(Decoder::Int8, false, &[Some(&[0, 0, 0, 0, 0, 0, 1, 0])]).unwrap();
    assert_eq!(array.as_primitive::<Int64Type>().value(0), 256);
    let array = read(Decoder::Float4, false, &[Some(&(-0.0_f32).to_be_bytes())]).unwrap();
    let zero = array.as_primitive::<Float32Type>().value(0);
    assert_eq!(zero.to_bits(), (-0.0_f32).to_bits());
    let array = read(Decoder::Oid, false, &[Some(&[0xff; 4])]).unwrap();
    assert_eq!(
        array.as_primitive::<Decimal128Type>().value(0),
        4_294_967_295
    );
}

#[test]
fn texts_and_bytes() {
    let array = read(Decoder::Jsonb, false, &[Some(b"\x01[1]")]).unwrap();
    assert_eq!(array.as_string::<i32>().value(0), "[1]");
    let array = read(Decoder::Uuid, false, &[Some(&[0xab; 16])]).unwrap();
    let uuid = "abababab-abab-abab-abab-abababababab";
    assert_eq!(array.as_string::<i32>().value(0), uuid);
    let bits: &[u8] = &[0, 0, 0, 4, 0b1010_0000];
    let array = read(Decoder::Bits, false, &[Some(bits)]).unwrap();
    assert_eq!(array.as_binary::<i32>().value(0), b"1010");
    let one: &[u8] = &[0, 0, 0, 1, 0x80];
    let array = read(Decoder::OneBit, false, &[Some(one)]).unwrap();
    assert!(array.as_boolean().value(0));
}

#[test]
fn dates_and_times_go_through_the_clock() {
    // 2000-01-01, and one and a half milliseconds after midnight, which Spark 4 cuts.
    let array = read(Decoder::Date, false, &[Some(&0_i32.to_be_bytes())]).unwrap();
    assert_eq!(array.as_primitive::<Date32Type>().value(0), 10_957);
    let array = read(Decoder::Time, false, &[Some(&1_500_i64.to_be_bytes())]).unwrap();
    let time = array.as_primitive::<TimestampMicrosecondType>();
    assert_eq!(time.value(0), 1_000);
    // Midnight one hour east of UTC.
    let mut field = 0_i64.to_be_bytes().to_vec();
    field.extend((-3_600_i32).to_be_bytes());
    let array = read(Decoder::TimeTz, false, &[Some(&field)]).unwrap();
    let time = array.as_primitive::<TimestampMicrosecondType>();
    assert_eq!(time.value(0), -3_600_000_000);
}

#[test]
fn a_value_of_the_wrong_shape_is_refused_and_appends_nothing() {
    let zone = utc();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut far_zone = 0_i64.to_be_bytes().to_vec();
    far_zone.extend(i32::MIN.to_be_bytes());
    let (before, past) = (i64::MIN.to_be_bytes(), 86_400_000_001_i64.to_be_bytes());
    let cases: &[(Decoder, &[u8])] = &[
        (Decoder::Bool, &[2]),
        (Decoder::OneBit, &[0, 0, 0, 2, 0]),
        (Decoder::Int4, &[0, 0, 0]),
        (Decoder::Float8, &[0; 9]),
        (Decoder::Text, &[0xff]),
        (Decoder::Uuid, &[0; 15]),
        (Decoder::Time, &before),
        (Decoder::Time, &past),
        (Decoder::TimeTz, &far_zone),
        (Decoder::TimeTz, &[0; 8]),
    ];
    for &(decoder, field) in cases {
        let mut column = Column::new(decoder, false).unwrap();
        let refused = column.append(Some(field), &clock);
        assert_eq!(refused, Err(ValueError::Malformed), "{decoder:?}");
        assert_eq!(column.finish().len(), 0, "{decoder:?}");
    }
}
