// SPDX-License-Identifier: Apache-2.0
//! The `hashCode` of a struct or an array that an expression in the call of a
//! `mode` makes (`mode(struct(a, b))`).
//!
//! Spark's partial phase counts what the expression gave, a
//! `GenericInternalRow` or a `GenericArrayData`: objects, whose hash goes over
//! their items. The states that leave the phase hold binary rows, so the
//! tables after it hash those ([`unsafe_row`]). A struct or an array inside
//! that comes from a column is a binary row in both.
//!
//! Checked against the hashes and the modes of Spark 4.2.0 (see the tests).

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;

use super::{out_of_range, spark_hash, unsafe_row};
use crate::error::Result;

/// How the value of a `mode` was made, as far as Spark's hash of it depends
/// on that.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BuiltValue {
    /// A value that isn't a struct or an array, or one that is read from a
    /// column.
    Read,
    /// A literal: all that is in it was made with it.
    Literal,
    /// A struct or an array made of these: one a field or an element.
    Parts(Vec<BuiltValue>),
}

impl BuiltValue {
    /// The most levels of [`BuiltValue::Parts`] in one another. What is made
    /// deeper counts as read; an encoded plan must not nest without a bound.
    pub const MAX_DEPTH: usize = 32;

    /// Whether a value of type `t` can be made this way. An array is a `List`:
    /// `array` and the array literals make no other.
    #[must_use]
    pub fn fits(&self, t: &DataType) -> bool {
        self.fits_within(t, Self::MAX_DEPTH)
    }

    fn fits_within(&self, t: &DataType, levels: usize) -> bool {
        let below = levels.checked_sub(1);
        let part = |p: &Self, t: &DataType| below.is_some_and(|below| p.fits_within(t, below));
        match (self, t) {
            (Self::Parts(_), _) if below.is_none() => false,
            (Self::Read, _) | (Self::Literal, DataType::Struct(_) | DataType::List(_)) => true,
            (Self::Parts(parts), DataType::Struct(fields)) => {
                parts.len() == fields.len()
                    && parts
                        .iter()
                        .zip(fields)
                        .all(|(p, f)| part(p, f.data_type()))
            }
            (Self::Parts(parts), DataType::List(f)) => parts.iter().all(|p| part(p, f.data_type())),
            _ => false,
        }
    }
}

/// The `hashCode` of the value at `row` of `col`, not NULL, made as `built`
/// says; `bytes` is room for a binary row.
pub(super) fn hash(
    col: &ArrayRef,
    row: usize,
    built: &BuiltValue,
    bytes: &mut Vec<u8>,
) -> Result<i32> {
    if *built == BuiltValue::Read {
        return unsafe_row::hash(col, row, bytes);
    }
    if let Some(col) = col.as_struct_opt() {
        let items = col.columns().iter().map(|c| (c, row));
        return items_hash(items, built, bytes);
    }
    let list = col.as_list_opt::<i32>().ok_or_else(out_of_range)?;
    let at = |i: usize| {
        let offset = list.value_offsets().get(i).copied();
        offset
            .and_then(|o| usize::try_from(o).ok())
            .ok_or_else(out_of_range)
    };
    let values = list.values();
    items_hash((at(row)?..at(row + 1)?).map(|i| (values, i)), built, bytes)
}

/// The hash over `items`, each a row of a column, of a value made as `built`.
fn items_hash<'a>(
    items: impl Iterator<Item = (&'a ArrayRef, usize)>,
    built: &BuiltValue,
    bytes: &mut Vec<u8>,
) -> Result<i32> {
    let mut hash = 37_i32;
    let mut n = 0;
    for (col, row) in items {
        let part = match built {
            BuiltValue::Parts(parts) => parts.get(n).ok_or_else(out_of_range)?,
            whole => whole,
        };
        let item = item_hash(col, row, part, bytes)?;
        hash = hash.wrapping_mul(37).wrapping_add(item);
        n += 1;
    }
    match built {
        BuiltValue::Parts(parts) if parts.len() != n => Err(out_of_range()),
        _ => Ok(hash),
    }
}

/// What an item adds: its `hashCode`, but 0 for a NULL and for `true`, and 1
/// for `false`.
fn item_hash(col: &ArrayRef, row: usize, built: &BuiltValue, bytes: &mut Vec<u8>) -> Result<i32> {
    if col.is_null(row) {
        return Ok(0);
    }
    match col.data_type() {
        DataType::Boolean => Ok(i32::from(!col.as_boolean().value(row))),
        DataType::Struct(_) | DataType::List(_) => hash(col, row, built, bytes),
        t => spark_hash(col, row, t, bytes),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int32Array, StructArray};
    use arrow_schema::Field;

    use super::super::unsafe_row::tests::{SIZES, cases};
    use super::super::{AggregateFunction, ModeAcc};
    use super::*;

    /// Arrays in one another, each made in the call, fit down to the limit.
    #[test]
    fn what_is_made_fits_down_to_the_most_levels() {
        let nested = |levels: usize| {
            (0..levels).fold((BuiltValue::Read, DataType::Int32), |(made, t), _| {
                let list = DataType::List(Arc::new(Field::new("item", t, true)));
                (BuiltValue::Parts(vec![made]), list)
            })
        };
        let (made, t) = nested(BuiltValue::MAX_DEPTH);
        assert!(made.fits(&t));
        let (made, t) = nested(BuiltValue::MAX_DEPTH + 1);
        assert!(!made.fits(&t));
    }

    /// What Spark 4.2.0 made of the series of [`cases`], each made of
    /// literals and `id` in the call: the `hashCode` of the first three
    /// objects, and the pick of `mode(<expression>)` in a `GROUP BY` over the
    /// first rows, as many as in [`SIZES`].
    #[rustfmt::skip]
    const MADE: [(&str, [i32; 3], [u32; 15]); 10] = [
        ("long", [1369, 1370, 1371], [0, 1, 2, 3, 24, 35, 35, 35, 35, 35, 52, 52, 52, 52, 52]),
        ("mixed", [525_112_843, -211_847_104, -855_957_713], [0, 1, 1, 3, 18, 33, 33, 33, 33, 33, 19, 19, 107, 107, 107]),
        ("arrl", [1369, 1370, 1371], [0, 0, 0, 6, 20, 20, 20, 20, 20, 20, 20, 20, 8, 173, 249]),
        ("arrb", [1_874_161, 1_875_530, 1_876_899], [0, 0, 0, 3, 22, 22, 33, 33, 33, 66, 66, 66, 102, 102, 102]),
        ("arrs", [-1_818_862_159, 1_412_513_870, 491_186_705], [0, 1, 2, 4, 15, 15, 5, 5, 8, 5, 71, 71, 71, 191, 191]),
        ("dec", [1_874_161, 1_370_878_304, -1_555_084_847], [0, 1, 2, 3, 3, 3, 3, 3, 3, 3, 71, 71, 123, 198, 299]),
        ("nest", [202_612, 202_686, 202_760], [0, 1, 2, 2, 28, 28, 25, 25, 50, 50, 88, 90, 90, 144, 144]),
        ("misc", [1_585_522_062, 700_790_078, -183_941_980], [0, 0, 0, 7, 20, 20, 20, 20, 20, 20, 20, 20, 20, 168, 266]),
        ("arrd", [50_653, 37_050_764, 74_050_875], [0, 1, 1, 6, 15, 15, 27, 27, 54, 84, 51, 51, 94, 13, 13]),
        ("arra", [151_996, 152_033, 152_070], [0, 0, 2, 8, 8, 37, 37, 37, 49, 49, 8, 8, 8, 37, 37]),
    ];

    #[test]
    fn made_values_hash_and_tie_as_spark_s_objects() {
        let cases = cases();
        assert_eq!(cases.len(), MADE.len());
        for (name, hashes, picks) in MADE {
            let case = cases.iter().find(|c| c.name == name).unwrap();
            let col = &case.col;
            for (row, want) in hashes.into_iter().enumerate() {
                let got = hash(col, row, &BuiltValue::Literal, &mut Vec::new()).unwrap();
                assert_eq!(got, want, "{name}, row {row}");
            }
            let value = BuiltValue::Literal;
            let mode = AggregateFunction::ModeBuilt { value };
            for (len, pick) in SIZES.into_iter().zip(picks) {
                let mut a = ModeAcc::new(col.data_type().clone(), &mode).unwrap();
                a.resize(1);
                let rows = col.slice(0, len as usize);
                a.fold(&vec![0; len as usize], &rows, &|_| true, None)
                    .unwrap();
                a.in_phases();
                let got = a.evaluate(&[0]).unwrap();
                assert_eq!(&got, &col.slice(pick as usize, 1), "{name}, {len}");
            }
        }
    }

    /// Spark 4.3.0's picks of `mode(array(id))` and of a nested struct in a
    /// `GROUP BY` that runs in one phase: its only table holds the objects,
    /// and the state's size counts the replay.
    #[test]
    fn one_phase_ties_made_values_as_objects() {
        let cases = cases();
        for (name, len, pick) in [
            ("arrl", 60, 41),
            ("arrl", 127, 41),
            ("arrl", 300, 134),
            ("nest", 10, 2),
            ("nest", 30, 11),
            ("nest", 44, 11),
            ("nest", 300, 88),
        ] {
            let col = &cases.iter().find(|c| c.name == name).unwrap().col;
            let rows = col.slice(0, len);
            let folded = |mode: &AggregateFunction| {
                let mut a = ModeAcc::new(col.data_type().clone(), mode).unwrap();
                a.resize(1);
                a.fold(&vec![0; len], &rows, &|_| true, None).unwrap();
                a
            };
            let value = BuiltValue::Literal;
            let made = folded(&AggregateFunction::ModeBuilt { value });
            let got = made.evaluate(&[0]).unwrap();
            assert_eq!(&got, &col.slice(pick, 1), "{name}, {len}");
            let read = folded(&AggregateFunction::Mode);
            // A tie of a read value builds a table in one phase too.
            assert!(read.replay_size(0, read.widest) > 0, "{name}, {len}");
            assert_eq!(made.size(), read.size(), "{name}, {len}");
        }
    }

    fn record(cols: Vec<ArrayRef>) -> ArrayRef {
        let field = |c: &ArrayRef| Field::new("c", c.data_type().clone(), true);
        let fields = cols.iter().map(field).collect();
        Arc::new(StructArray::new(fields, cols, None))
    }

    /// A struct in a made one is hashed as a row when it was read, and as an
    /// object when it was made too.
    #[test]
    fn what_was_read_hashes_as_a_row_in_what_was_made() {
        let inner = record(vec![Arc::new(Int32Array::from(vec![7, 8]))]);
        let outer = record(vec![Arc::clone(&inner)]);
        let bytes = &mut Vec::new();
        let row = unsafe_row::hash(&inner, 1, bytes).unwrap();
        let read = BuiltValue::Parts(vec![BuiltValue::Read]);
        let made = BuiltValue::Parts(vec![read.clone()]);
        let step = 37_i32 * 37;
        let got = hash(&outer, 1, &read, bytes).unwrap();
        assert_eq!(got, step.wrapping_add(row));
        let got = hash(&outer, 1, &made, bytes).unwrap();
        assert_eq!(got, step + (step + 8));
    }

    #[test]
    fn null_and_booleans_hash_as_scala_s() {
        let flags = BooleanArray::from(vec![Some(true), Some(false), None]);
        let col = record(vec![Arc::new(flags)]);
        let got = [0, 1, 2].map(|row| hash(&col, row, &BuiltValue::Literal, &mut Vec::new()));
        let step = 37 * 37;
        assert_eq!(got.map(Result::unwrap), [step, step + 1, step]);
    }

    #[test]
    fn parts_deeper_than_the_limit_are_refused() {
        let nested = |levels: usize| {
            let made = (1..levels).fold(BuiltValue::Parts(Vec::new()), |v, _| {
                BuiltValue::Parts(vec![v])
            });
            let t = (0..levels).fold(DataType::Int32, |t, _| {
                DataType::List(Arc::new(Field::new("element", t, true)))
            });
            made.fits(&t)
        };
        assert!(nested(BuiltValue::MAX_DEPTH));
        assert!(!nested(BuiltValue::MAX_DEPTH + 1));
    }

    #[test]
    fn a_way_that_the_type_has_not_is_refused() {
        use BuiltValue::{Literal, Parts, Read};
        let int = DataType::Int32;
        let list = DataType::List(Arc::new(Field::new("element", int.clone(), true)));
        let fields = [("a", int.clone()), ("b", list.clone())];
        let record = DataType::Struct(fields.map(|(n, t)| Arc::new(Field::new(n, t, true))).into());
        for (value, t, fits) in [
            (Read, &int, true),
            (Literal, &int, false),
            (Parts(vec![]), &int, false),
            (Parts(vec![]), &list, true),
            (Parts(vec![Read, Read]), &list, true),
            (Parts(vec![Literal]), &list, false),
            (Parts(vec![Read, Literal]), &record, true),
            (Parts(vec![Read, Parts(vec![Read])]), &record, true),
            (Parts(vec![Read]), &record, false),
            (Parts(vec![Literal, Read]), &record, false),
        ] {
            assert_eq!(value.fits(t), fits, "{value:?}, {t}");
            let mode = AggregateFunction::ModeBuilt { value };
            assert_eq!(
                ModeAcc::new(t.clone(), &mode).is_ok(),
                fits,
                "{mode:?}, {t}"
            );
        }
    }
}
