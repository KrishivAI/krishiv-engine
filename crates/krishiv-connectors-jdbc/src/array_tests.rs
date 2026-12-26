// SPDX-License-Identifier: Apache-2.0

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef};
use krishiv_kernels::datetime::resolve_zone;

use super::{ArrayColumn, arrow_type};
use crate::binary::ValueError;
use crate::clock::{Clock, SparkLine};
use crate::types::Decoder;

/// The server's binary form of an array with `sizes` and `elements`.
fn value(sizes: &[i32], elements: &[Option<&[u8]>]) -> Vec<u8> {
    let mut out = i32::try_from(sizes.len()).unwrap().to_be_bytes().to_vec();
    out.extend([0; 8]);
    for size in sizes {
        out.extend(size.to_be_bytes());
        out.extend(1_i32.to_be_bytes());
    }
    for element in elements {
        match element {
            Some(bytes) => {
                out.extend(i32::try_from(bytes.len()).unwrap().to_be_bytes());
                out.extend_from_slice(bytes);
            }
            None => out.extend((-1_i32).to_be_bytes()),
        }
    }
    out
}

fn read(
    decoder: Decoder,
    dimensions: usize,
    fields: &[Option<&[u8]>],
) -> Result<ArrayRef, ValueError> {
    let zone = resolve_zone("UTC").map_err(|_| ValueError::Malformed)?;
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut column = ArrayColumn::new(decoder, false, dimensions)?;
    for field in fields {
        column.append(*field, &clock)?;
    }
    let array = column.finish().map_err(|_| ValueError::Malformed)?;
    assert_eq!(*array.data_type(), arrow_type(decoder, false, dimensions));
    Ok(array)
}

#[test]
fn one_dimension_with_nulls_and_an_empty_array() {
    let one = 1_i32.to_be_bytes();
    let full = value(&[2], &[Some(&one), None]);
    let empty = value(&[], &[]);
    let array = read(Decoder::Int4, 1, &[Some(&full), None, Some(&empty)]).unwrap();
    let list = array.as_list::<i32>();
    assert_eq!(list.value_offsets(), [0, 2, 2, 2]);
    assert!(list.is_null(1) && !list.is_null(2));
    let values = list.values().as_primitive::<Int32Type>();
    assert_eq!(values.value(0), 1);
    assert!(values.is_null(1));
}

#[test]
fn two_dimensions_nest_row_by_row() {
    let numbers: Vec<[u8; 4]> = (1..=6_i32).map(i32::to_be_bytes).collect();
    let elements: Vec<Option<&[u8]>> = numbers.iter().map(|n| Some(n.as_slice())).collect();
    let field = value(&[2, 3], &elements);
    let array = read(Decoder::Int4, 2, &[Some(&field)]).unwrap();
    let outer = array.as_list::<i32>();
    assert_eq!(outer.value_offsets(), [0, 2]);
    let inner = outer.values().as_list::<i32>();
    assert_eq!(inner.value_offsets(), [0, 3, 6]);
}

#[test]
fn another_number_of_dimensions_is_a_mismatch() {
    let one = 1_i32.to_be_bytes();
    let field = value(&[1], &[Some(&one)]);
    assert_eq!(
        read(Decoder::Int4, 2, &[Some(&field)]).unwrap_err(),
        ValueError::Mismatch
    );
}

#[test]
fn a_time_in_an_array_is_a_mismatch_and_a_null_is_not() {
    let time = 0_i64.to_be_bytes();
    let held = value(&[1], &[Some(&time)]);
    let null = value(&[1], &[None]);
    assert_eq!(
        read(Decoder::Time, 1, &[Some(&held)]).unwrap_err(),
        ValueError::Mismatch
    );
    assert_eq!(read(Decoder::Time, 1, &[Some(&null)]).unwrap().len(), 1);
}

#[test]
fn a_null_bit_string_and_an_oid() {
    let null = value(&[1], &[None]);
    let array = read(Decoder::Bits, 1, &[Some(&null)]).unwrap();
    let values = array.as_list::<i32>().values().as_binary::<i32>();
    assert_eq!(values.value(0), b"NULL");

    let max = u32::MAX.to_be_bytes();
    let field = value(&[1], &[Some(&max)]);
    let array = read(Decoder::ElementOid, 1, &[Some(&field)]).unwrap();
    let values = array.as_list::<i32>().values().as_primitive::<Int64Type>();
    assert_eq!(values.value(0), i64::from(u32::MAX));
}

#[test]
fn sizes_the_bytes_cannot_hold_are_refused() {
    for field in [
        value(&[i32::MAX, i32::MAX], &[]),
        value(&[1_000_000], &[None]),
        value(&[0], &[]),
        value(&[-1], &[]),
        value(&[1], &[None, None]),
        vec![0, 0, 0, 1],
    ] {
        // The value's own first word, so the sizes are what is refused.
        let dimensions = usize::from(field[3]);
        assert_eq!(
            read(Decoder::Int4, dimensions, &[Some(&field)]).unwrap_err(),
            ValueError::Malformed
        );
    }
}
