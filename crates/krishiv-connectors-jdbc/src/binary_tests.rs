// SPDX-License-Identifier: Apache-2.0
//! Tests of the binary value forms.

use super::*;

/// The wire form of a `numeric`: digit groups in base 10000, the first worth `10000^weight`.
fn wire(weight: i16, sign: u16, groups: &[u16]) -> Vec<u8> {
    let count = u16::try_from(groups.len()).unwrap();
    [count, weight.cast_unsigned(), sign, 0]
        .iter()
        .chain(groups)
        .flat_map(|word| word.to_be_bytes())
        .collect()
}

#[test]
fn numeric_is_scaled_and_rounded_half_up() {
    // 12345.6789
    let value = wire(1, POSITIVE, &[1, 2345, 6789]);
    assert_eq!(numeric(&value, 38, 18), Ok(12_345_678_900_000_000_000_000));
    assert_eq!(numeric(&value, 9, 4), Ok(123_456_789));
    assert_eq!(numeric(&value, 8, 2), Ok(1_234_568));
    assert_eq!(numeric(&value, 5, 0), Ok(12_346));
    let negative = wire(1, NEGATIVE, &[1, 2345, 6789]);
    assert_eq!(numeric(&negative, 8, 2), Ok(-1_234_568));
}

#[test]
fn numeric_below_the_scale_rounds_on_the_first_dropped_digit() {
    // 0.00005 and 0.00004999
    let half = wire(-2, POSITIVE, &[5000]);
    assert_eq!(numeric(&half, 10, 4), Ok(1));
    assert_eq!(numeric(&wire(-2, NEGATIVE, &[5000]), 10, 4), Ok(-1));
    assert_eq!(numeric(&wire(-2, POSITIVE, &[4999]), 10, 4), Ok(0));
    // 0.000000005 is far below the last place kept.
    assert_eq!(numeric(&wire(-3, POSITIVE, &[5000]), 10, 4), Ok(0));
}

#[test]
fn numeric_zero_has_no_groups() {
    assert_eq!(numeric(&wire(0, POSITIVE, &[]), 38, 18), Ok(0));
}

#[test]
fn numeric_that_does_not_fit_is_out_of_range() {
    for sign in [NOT_A_NUMBER, INFINITY, MINUS_INFINITY] {
        assert_eq!(
            numeric(&wire(0, sign, &[]), 38, 18),
            Err(ValueError::OutOfRange)
        );
    }
    let hundred = wire(0, POSITIVE, &[100]);
    assert_eq!(numeric(&hundred, 3, 0), Ok(100));
    assert_eq!(numeric(&hundred, 2, 0), Err(ValueError::OutOfRange));
    // Rounding can carry a value over the precision.
    let nearly = wire(-1, POSITIVE, &[9995]);
    assert_eq!(numeric(&nearly, 3, 3), Err(ValueError::OutOfRange));
    assert_eq!(
        numeric(&wire(i16::MAX, POSITIVE, &[1]), 38, 18),
        Err(ValueError::OutOfRange)
    );
}

#[test]
fn numeric_of_the_wrong_shape_is_refused() {
    let good = wire(0, POSITIVE, &[1]);
    for length in 0..good.len() {
        let part = good.get(..length).unwrap();
        assert_eq!(numeric(part, 38, 0), Err(ValueError::Malformed), "{length}");
    }
    assert_eq!(
        numeric(&wire(0, 0x1234, &[1]), 38, 0),
        Err(ValueError::Malformed)
    );
    assert_eq!(
        numeric(&wire(0, POSITIVE, &[10_000]), 38, 0),
        Err(ValueError::Malformed)
    );
}

#[test]
fn prints_uuid_jsonb_and_bits() {
    let bytes: Vec<u8> = (0..16).collect();
    assert_eq!(
        uuid(&bytes).as_deref(),
        Ok("00010203-0405-0607-0809-0a0b0c0d0e0f")
    );
    assert_eq!(uuid(&bytes[1..]), Err(ValueError::Malformed));
    assert_eq!(jsonb(b"\x01{\"a\": 1}"), Ok("{\"a\": 1}"));
    assert_eq!(jsonb(b"\x02{}"), Err(ValueError::Malformed));
    assert_eq!(bit_digits(&[0, 0, 0, 4, 0b1010_0000]), Ok(b"1010".to_vec()));
    assert_eq!(bit_digits(&[0, 0, 0, 9, 0]), Err(ValueError::Malformed));
    assert_eq!(boolean(&[1]), Ok(true));
    assert_eq!(boolean(&[2]), Err(ValueError::Malformed));
}
