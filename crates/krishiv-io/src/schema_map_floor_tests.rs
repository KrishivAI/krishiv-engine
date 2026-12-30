// SPDX-License-Identifier: Apache-2.0
//! Tests of the floor of a nanosecond timestamp cut to microseconds.

use super::*;

/// A nanosecond column read under the other zone label still floors to the table's precision,
/// and the result carries the table's label.
#[test]
fn a_relabelled_nanosecond_read_floors_to_the_table_precision() {
    use krishiv_types::DataType as K;
    let ltz9 = K::TimestampNanos { precision: 9 }.to_arrow_field("t", true);
    let ntz7 = K::TimestampNtzNanos { precision: 7 }.to_arrow_field("t", true);
    let ntz9 = K::TimestampNtzNanos { precision: 9 }.to_arrow_field("t", true);
    let ltz8 = K::TimestampNanos { precision: 8 }.to_arrow_field("t", true);
    assert_eq!(nanos_cut(&ntz7, &ltz9), Some(100));
    assert_eq!(nanos_cut(&ltz8, &ntz9), Some(10));
    assert_eq!(nanos_cut(&ntz9, &ltz9), None);
    let a: ArrayRef = Arc::new(
        PrimitiveArray::<TimestampNanosecondType>::from(vec![123_456_789]).with_timezone("UTC"),
    );
    let out = convert(&a, &Conv::FloorNanos(100), ntz7.data_type()).unwrap();
    assert_eq!(out.data_type(), ntz7.data_type());
    assert_eq!(
        out.as_primitive::<TimestampNanosecondType>().value(0),
        123_456_700
    );
}

/// A value whose floor to the precision is below the `i64` carrier is `DATETIME_OVERFLOW`, not a
/// panic or a wrap to 2262; one step above floors as usual.
#[test]
fn a_floor_below_the_nanosecond_carrier_overflows() {
    let target = DataType::Timestamp(TimeUnit::Nanosecond, None);
    let floor = |v: i64, unit: i64| {
        let a: ArrayRef = Arc::new(PrimitiveArray::<TimestampNanosecondType>::from(vec![v]));
        convert(&a, &Conv::FloorNanos(unit), &target)
            .map(|a| a.as_primitive::<TimestampNanosecondType>().value(0))
    };
    // `i64::MIN + 8` is a multiple of 100: below it, the floor at precision 7 or 8 leaves the carrier.
    for (v, unit) in [
        (i64::MIN, 100),
        (i64::MIN + 7, 100),
        (i64::MIN, 10),
        (i64::MIN + 7, 10),
    ] {
        let err = floor(v, unit).unwrap_err().to_string();
        assert!(err.contains("DATETIME_OVERFLOW"), "{v} {unit}: {err}");
    }
    assert_eq!(floor(i64::MIN + 8, 100).unwrap(), i64::MIN + 8);
    assert_eq!(floor(i64::MIN + 91, 100).unwrap(), i64::MIN + 8);
    assert_eq!(floor(i64::MIN + 9, 10).unwrap(), i64::MIN + 8);
    assert_eq!(floor(i64::MIN, 1).unwrap(), i64::MIN);
    assert_eq!(floor(-1, 100).unwrap(), -100);
}

/// QA3-10: a table read makes every field nullable, but a spatial or variant value's carrier struct is one
/// value: its children stay as the engine builds them, so the functions over it still bind.
#[test]
fn carrier_structs_keep_their_children_when_read_as_nullable() {
    use krishiv_types::{DataType as K, Srid};
    let geometry = K::Geometry {
        srid: Srid::Fixed(4326),
    }
    .to_arrow();
    let geography = K::Geography {
        srid: Srid::Fixed(4326),
    }
    .to_arrow();
    let variant = K::Variant.to_arrow();
    for carrier in [&geometry, &geography, &variant] {
        assert_eq!(&as_nullable_type(carrier), carrier);
    }
    let plain = DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int32, false)]));
    let DataType::Struct(relaxed) = as_nullable_type(&plain) else {
        panic!("a struct stays a struct");
    };
    assert!(relaxed[0].is_nullable());
}
