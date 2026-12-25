// SPDX-License-Identifier: Apache-2.0
//! The order part of a top-N state key: bytes whose order is the `ORDER BY`'s, each column's direction and null
//! placement applied.
//!
//! Each column's value is its `norm v1` code (ascending, NULL first, prefix-free), changed in two ways:
//! - the leading NULL byte says where NULLs go, whatever the direction: `0x00` before every value (`0x01`), `0x02`
//!   after;
//! - under `DESC` every byte after it is inverted. A prefix-free code stays prefix-free when inverted, so two values
//!   differ at a byte both have and the inverted order is exactly the reverse.
//!
//! NULLs inside an array or a struct are the smallest elements and follow the direction, as in Spark: `NULLS FIRST` and
//! `NULLS LAST` move only the key's own NULL.
//!
//! The bytes are persisted: a change needs a new state name.

use arrow_array::ArrayRef;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::rows::norm_key::NormKeyEncoder;
use krishiv_exec::{Result, SortKey};
use krishiv_types::DataType;

const NULL_FIRST: u8 = 0x00;
const VALID: u8 = 0x01;
const NULL_LAST: u8 = 0x02;

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

/// One `ORDER BY` column.
#[derive(Debug)]
struct OrderColumn {
    encoder: NormKeyEncoder,
    descending: bool,
    nulls_first: bool,
}

/// Encodes the `ORDER BY` columns of a batch's rows.
#[derive(Debug)]
pub(crate) struct OrderKeyEncoder {
    columns: Vec<OrderColumn>,
}

impl OrderKeyEncoder {
    /// An encoder for `keys`, whose types are `types` in the same order.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the counts differ or a type has no order in Spark.
    pub(crate) fn new(keys: &[SortKey], types: &[DataType]) -> Result<Self> {
        if keys.len() != types.len() {
            return Err(internal(format!(
                "an order key has {} columns but {} types",
                keys.len(),
                types.len()
            )));
        }
        let columns = keys
            .iter()
            .zip(types)
            .map(|(key, data_type)| {
                if data_type
                    .any_type(&|t| matches!(t, DataType::Map(_) | DataType::CalendarInterval))
                {
                    return Err(internal(format!(
                        "a stream cannot be ordered by {data_type}"
                    )));
                }
                Ok(OrderColumn {
                    encoder: NormKeyEncoder::new(std::slice::from_ref(data_type))?,
                    descending: key.descending,
                    nulls_first: key.nulls_first,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self { columns })
    }

    /// Whether a column has a collation other than `UTF8_BINARY`: the state name then carries the collation version.
    pub(crate) fn collated(&self) -> bool {
        self.columns.iter().any(|c| c.encoder.collated())
    }

    /// The order key of each of the `num_rows` rows; `arrays` holds the order columns, in the order of the keys.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the arrays do not match the keys.
    pub(crate) fn encode(&self, arrays: &[ArrayRef], num_rows: usize) -> Result<Vec<Vec<u8>>> {
        if arrays.len() != self.columns.len() {
            return Err(internal(format!(
                "an order key got {} columns instead of {}",
                arrays.len(),
                self.columns.len()
            )));
        }
        let mut keys = vec![Vec::new(); num_rows];
        for (column, array) in self.columns.iter().zip(arrays) {
            let codes = column
                .encoder
                .encode(std::slice::from_ref(array), num_rows)?;
            for (key, code) in keys.iter_mut().zip(codes) {
                match code.split_first() {
                    Some((&VALID, body)) => {
                        key.push(VALID);
                        if column.descending {
                            key.extend(body.iter().map(|b| !b));
                        } else {
                            key.extend_from_slice(body);
                        }
                    }
                    Some((_, [])) => key.push(if column.nulls_first {
                        NULL_FIRST
                    } else {
                        NULL_LAST
                    }),
                    _ => return Err(internal("an order column's code has no NULL byte")),
                }
            }
        }
        Ok(keys)
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;
    use std::sync::Arc;

    use arrow_array::builder::{Int64Builder, ListBuilder};
    use arrow_array::{Array, Float64Array, Int64Array, StringArray};
    use proptest::prelude::*;

    use super::*;

    const PLACEMENTS: [(bool, bool); 4] =
        [(false, true), (false, false), (true, true), (true, false)];

    fn key(descending: bool, nulls_first: bool) -> SortKey {
        SortKey {
            column: 0,
            descending,
            nulls_first,
        }
    }

    fn encode(keys: &[SortKey], types: &[DataType], arrays: &[ArrayRef]) -> Vec<Vec<u8>> {
        let rows = arrays[0].len();
        OrderKeyEncoder::new(keys, types)
            .unwrap()
            .encode(arrays, rows)
            .unwrap()
    }

    /// `ascending` holds a NULL at index 0, then values in strictly ascending order: checks every pair of rows.
    fn check_order(data_type: &DataType, ascending: &ArrayRef) {
        assert!(ascending.is_null(0));
        for (descending, nulls_first) in PLACEMENTS {
            let codes = encode(
                &[key(descending, nulls_first)],
                std::slice::from_ref(data_type),
                std::slice::from_ref(ascending),
            );
            for a in 0..codes.len() {
                for b in 0..codes.len() {
                    let expected = match (a, b) {
                        (0, 0) => Ordering::Equal,
                        (0, _) if nulls_first => Ordering::Less,
                        (0, _) => Ordering::Greater,
                        (_, 0) if nulls_first => Ordering::Greater,
                        (_, 0) => Ordering::Less,
                        _ if descending => b.cmp(&a),
                        _ => a.cmp(&b),
                    };
                    assert_eq!(
                        codes[a].cmp(&codes[b]),
                        expected,
                        "{data_type} rows {a}, {b}, descending {descending}, nulls first {nulls_first}"
                    );
                    assert!(
                        a == b || !codes[b].starts_with(&codes[a]),
                        "{data_type}: row {a} is a prefix of row {b}"
                    );
                }
            }
        }
    }

    #[test]
    fn numbers_order_with_nan_last() {
        check_order(
            &DataType::Long,
            &(Arc::new(Int64Array::from(vec![
                None,
                Some(i64::MIN),
                Some(-1),
                Some(0),
                Some(1),
                Some(i64::MAX),
            ])) as ArrayRef),
        );
        check_order(
            &DataType::Double,
            &(Arc::new(Float64Array::from(vec![
                None,
                Some(f64::NEG_INFINITY),
                Some(-1.5),
                Some(0.0),
                Some(f64::MIN_POSITIVE),
                Some(f64::INFINITY),
                Some(f64::NAN),
            ])) as ArrayRef),
        );
    }

    #[test]
    fn negative_zero_and_other_nans_are_equal_keys() {
        let nan = f64::from_bits(0xFFF8_0000_0000_0001);
        let values: ArrayRef = Arc::new(Float64Array::from(vec![0.0, -0.0, f64::NAN, nan]));
        for (descending, nulls_first) in PLACEMENTS {
            let codes = encode(
                &[key(descending, nulls_first)],
                &[DataType::Double],
                std::slice::from_ref(&values),
            );
            assert_eq!(codes[0], codes[1]);
            assert_eq!(codes[2], codes[3]);
        }
    }

    #[test]
    fn strings_order_by_bytes_with_zero_bytes_and_prefixes() {
        check_order(
            &DataType::String,
            &(Arc::new(StringArray::from(vec![
                None,
                Some(""),
                Some("\0"),
                Some("\0\0"),
                Some("\0a"),
                Some("a"),
                Some("a\0"),
                Some("a\0b"),
                Some("aa"),
                Some("b"),
                Some("é"),
            ])) as ArrayRef),
        );
    }

    #[test]
    fn a_null_inside_an_array_follows_the_direction() {
        let mut lists = ListBuilder::new(Int64Builder::new());
        lists.append_null();
        for list in [
            vec![],
            vec![None],
            vec![None, Some(1)],
            vec![Some(1)],
            vec![Some(1), None],
            vec![Some(1), Some(-5)],
            vec![Some(2)],
        ] {
            lists.append_value(list);
        }
        let lists: ArrayRef = Arc::new(lists.finish());
        let data_type = DataType::from_arrow(lists.data_type()).unwrap();
        check_order(&data_type, &lists);
    }

    #[test]
    fn later_columns_break_ties_in_their_own_direction() {
        let names: ArrayRef = Arc::new(StringArray::from(vec!["a", "a", "ab", "a"]));
        let numbers: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(9), None]));
        let codes = encode(
            &[key(false, true), key(true, false)],
            &[DataType::String, DataType::Long],
            &[names, numbers],
        );
        let mut rows: Vec<usize> = (0..4).collect();
        rows.sort_by(|&a, &b| codes[a].cmp(&codes[b]));
        assert_eq!(rows, [1, 0, 3, 2]);
    }

    #[test]
    fn a_wrong_shape_or_type_is_refused() {
        assert!(OrderKeyEncoder::new(&[key(false, true)], &[]).is_err());
        assert!(OrderKeyEncoder::new(&[key(false, true)], &[DataType::CalendarInterval]).is_err());
        let encoder = OrderKeyEncoder::new(&[key(false, true)], &[DataType::Long]).unwrap();
        assert!(encoder.encode(&[], 0).is_err());
    }

    proptest! {
        #[test]
        fn any_strings_order_as_their_bytes(a in ".{0,6}", b in ".{0,6}", descending: bool) {
            let values: ArrayRef = Arc::new(StringArray::from(vec![a.as_str(), b.as_str()]));
            let codes = encode(&[key(descending, true)], &[DataType::String], &[values]);
            let order = a.as_bytes().cmp(b.as_bytes());
            let expected = if descending { order.reverse() } else { order };
            prop_assert_eq!(codes[0].cmp(&codes[1]), expected);
        }
    }
}
