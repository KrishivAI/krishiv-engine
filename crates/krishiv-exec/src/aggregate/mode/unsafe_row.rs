// SPDX-License-Identifier: Apache-2.0
//! The bytes of Spark's `UnsafeRow` and `UnsafeArrayData`, whose Murmur3 is
//! the `hashCode` of a struct or an array in the table of a `mode`.
//!
//! Checked against the hashes and the modes of Spark 4.2.0 (see the tests).
//! Both start with their nulls (a bit an item, in words of 8 bytes) and a slot
//! an item, an array after its length:
//! - a row's slot is 8 bytes; an array's is as wide as its element, and all of
//!   them together are padded to 8;
//! - a value of up to 8 bytes is in its slot, the rest of which is zero;
//! - any other is behind the slots, padded to 8, and its slot holds where it
//!   starts, from the start of the row or array it is in, and its length;
//! - a decimal of more than 18 digits is of the second kind, as the fewest
//!   big-endian bytes that hold it. A row keeps 16 bytes for one, also for a
//!   NULL; an array only what it takes.
//!
//! There is no floating point: the accumulator refuses a nested one.

use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use arrow_array::{Array, ArrayRef};
use arrow_buffer::ArrowNativeType;
use arrow_schema::{DataType, IntervalUnit, TimeUnit};
use krishiv_types::DataType as SparkType;

use super::{byte_key, int_key, out_of_range};
use crate::error::{Result, internal};

/// The most digits of a decimal that is held as a `long`.
const LONG_DIGITS: u8 = 18;

/// The bytes a row keeps for a wider decimal.
const WIDE_BYTES: usize = 16;

/// Whether [`hash`] knows the struct or array type `t`.
pub(super) fn known(t: &DataType) -> bool {
    matches!(t, DataType::Struct(_) | DataType::List(_))
        && encodes(t)
        && SparkType::from_arrow(t).is_ok_and(|t| plain(&t))
}

/// Whether [`write`] takes the Arrow type `t`.
fn encodes(t: &DataType) -> bool {
    match t {
        DataType::Struct(fields) => fields.iter().all(|f| encodes(f.data_type())),
        DataType::List(f) => encodes(f.data_type()),
        t => width(t).is_some() || is_bytes(t) || matches!(t, DataType::Decimal128(..)),
    }
}

/// Whether Spark hashes the bytes of a `t` as they are. It doesn't for a
/// collated string, and what the other types left out hold in a row is not
/// written here.
fn plain(t: &SparkType) -> bool {
    match t {
        SparkType::Array(a) => plain(a.element_type()),
        SparkType::Struct(s) => s.fields().iter().all(|f| plain(f.data_type())),
        SparkType::CollatedString(c) => c.is_utf8_binary(),
        SparkType::Boolean
        | SparkType::Byte
        | SparkType::Short
        | SparkType::Integer
        | SparkType::Long
        | SparkType::String
        | SparkType::Binary
        | SparkType::Decimal(_)
        | SparkType::Date
        | SparkType::Timestamp
        | SparkType::TimestampNtz
        | SparkType::YearMonthInterval { .. }
        | SparkType::DayTimeInterval { .. } => true,
        _ => false,
    }
}

/// The bytes of a `t` that is held in its slot.
fn width(t: &DataType) -> Option<usize> {
    Some(match t {
        DataType::Boolean | DataType::Int8 => 1,
        DataType::Int16 => 2,
        DataType::Int32 | DataType::Date32 | DataType::Interval(IntervalUnit::YearMonth) => 4,
        DataType::Int64
        | DataType::Timestamp(TimeUnit::Microsecond, _)
        | DataType::Duration(TimeUnit::Microsecond)
        | DataType::Decimal64(..) => 8,
        DataType::Decimal128(digits, _) if *digits <= LONG_DIGITS => 8,
        _ => return None,
    })
}

fn is_bytes(t: &DataType) -> bool {
    use DataType as T;
    matches!(t, T::Utf8 | T::Utf8View | T::Binary | T::BinaryView)
}

/// The `hashCode` of the struct or array at `row` of `col`, not NULL and of a
/// [`known`] type; `bytes` is room for its row.
pub(super) fn hash(col: &ArrayRef, row: usize, bytes: &mut Vec<u8>) -> Result<i32> {
    bytes.clear();
    write(col, row, bytes)?;
    Ok(krishiv_kernels::hash::murmur3_bytes(bytes, 42))
}

/// Appends the row or array data of the value at `row` of `col`.
fn write(col: &ArrayRef, row: usize, out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    if let Some(col) = col.as_struct_opt() {
        let items = col.columns().iter().map(|c| (c, row));
        return write_items(items, start, 8, WIDE_BYTES, out);
    }
    let Some(list) = col.as_list_opt::<i32>() else {
        let t = col.data_type();
        return Err(internal(format!("a mode key of type {t} as a row")));
    };
    let at = |i: usize| {
        let offset = list.value_offsets().get(i).copied();
        offset
            .and_then(|o| usize::try_from(o).ok())
            .ok_or_else(out_of_range)
    };
    let (from, to) = (at(row)?, at(row + 1)?);
    let values = list.values();
    let len = u64::try_from(to.saturating_sub(from)).map_err(|_| out_of_range())?;
    out.extend(len.to_le_bytes());
    let items = (from..to).map(|i| (values, i));
    let slot = width(values.data_type()).unwrap_or(8);
    write_items(items, start, slot, 0, out)
}

/// Appends the nulls, the slots of `slot` bytes and what is behind them of
/// `items`, each a row of a column, to the row or array that began at `start`.
/// A wide decimal takes `wide` bytes at least.
fn write_items<'a>(
    items: impl ExactSizeIterator<Item = (&'a ArrayRef, usize)>,
    start: usize,
    slot: usize,
    wide: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    let n = items.len();
    let nulls = out.len();
    let slots = nulls + n.div_ceil(64) * 8;
    out.resize(slots + (n * slot).next_multiple_of(8), 0);
    for (i, (col, row)) in items.enumerate() {
        let to = slots + i * slot;
        let null = col.is_null(row);
        if null {
            *out.get_mut(nulls + i / 8).ok_or_else(out_of_range)? |= 1 << (i % 8);
        }
        let t = col.data_type();
        if let Some(width) = width(t) {
            if !null {
                let bytes = slot_bits(col, row)?.to_le_bytes();
                put(out, to, bytes.get(..width).ok_or_else(out_of_range)?)?;
            }
            continue;
        }
        let at = out.len();
        let len = if matches!(t, DataType::Decimal128(..)) {
            if null && wide == 0 {
                continue;
            }
            let len = if null {
                0
            } else {
                let v = col.as_primitive::<Decimal128Type>().value(row);
                extend_fewest(out, v)
            };
            out.resize(out.len().max(at + wide), 0);
            len
        } else if null {
            continue;
        } else if is_bytes(t) {
            let bytes = byte_key(col, row)?;
            out.extend_from_slice(bytes);
            bytes.len()
        } else {
            write(col, row, out)?;
            out.len() - at
        };
        out.resize(out.len().next_multiple_of(8), 0);
        let (Ok(at), Ok(len)) = (u32::try_from(at - start), u32::try_from(len)) else {
            return Err(internal("a mode key past 2^32 bytes".to_owned()));
        };
        put(
            out,
            to,
            &(u64::from(at) << 32 | u64::from(len)).to_le_bytes(),
        )?;
    }
    Ok(())
}

/// An upper bound of the bytes [`write`] appends for each row of `a`: a NULL
/// inside takes what a value does. Empty if its type is not [`known`].
pub(in crate::aggregate) fn row_lens(a: &dyn Array) -> Vec<usize> {
    if known(a.data_type()) {
        nested_lens(a)
    } else {
        Vec::new()
    }
}

/// [`row_lens`] of a struct or array column.
fn nested_lens(a: &dyn Array) -> Vec<usize> {
    let slots = |n: usize, slot: usize| n.div_ceil(64) * 8 + (n * slot).next_multiple_of(8);
    if let Some(a) = a.as_struct_opt() {
        let mut lens = vec![slots(a.num_columns(), 8); a.len()];
        for c in a.columns() {
            for (l, c) in lens.iter_mut().zip(lens_behind(c.as_ref())) {
                *l += c;
            }
        }
        return lens;
    }
    let Some(a) = a.as_list_opt::<i32>() else {
        return vec![0; a.len()];
    };
    let (offsets, values) = (a.value_offsets(), a.values());
    let slot = width(values.data_type()).unwrap_or(8);
    let first = offsets.first().map_or(0, |o| o.as_usize());
    let last = offsets.last().map_or(0, |o| o.as_usize());
    let values = values.slice(first, last.saturating_sub(first));
    let mut behind = lens_behind(values.as_ref()).into_iter();
    spans(offsets)
        .map(|n| 8 + slots(n, slot) + behind.by_ref().take(n).sum::<usize>())
        .collect()
}

/// The bytes behind the slots for each row of `a`, at most.
fn lens_behind(a: &dyn Array) -> Vec<usize> {
    fn padded(len: usize) -> usize {
        len.next_multiple_of(8)
    }
    let views = |views: &[u128]| {
        let len = |v: &u128| usize::try_from(v & 0xFFFF_FFFF).unwrap_or(0);
        views.iter().map(|v| padded(len(v))).collect()
    };
    match a.data_type() {
        t if width(t).is_some() => vec![0; a.len()],
        DataType::Decimal128(..) => vec![WIDE_BYTES; a.len()],
        DataType::Utf8 => spans(a.as_string::<i32>().value_offsets())
            .map(padded)
            .collect(),
        DataType::Binary => spans(a.as_binary::<i32>().value_offsets())
            .map(padded)
            .collect(),
        DataType::Utf8View => views(a.as_string_view().views()),
        DataType::BinaryView => views(a.as_binary_view().views()),
        _ => nested_lens(a),
    }
}

/// How many items each row of `offsets` has.
fn spans(offsets: &[i32]) -> impl Iterator<Item = usize> {
    offsets.windows(2).map(|w| {
        let n = w.first().zip(w.last());
        n.map_or(0, |(s, e)| e.as_usize().saturating_sub(s.as_usize()))
    })
}

/// Writes `bytes` over those at `at`.
fn put(out: &mut [u8], at: usize, bytes: &[u8]) -> Result<()> {
    out.get_mut(at..at + bytes.len())
        .ok_or_else(out_of_range)?
        .copy_from_slice(bytes);
    Ok(())
}

/// The value at `row` of `col`, of a type with a [`width`], in the low bytes.
fn slot_bits(col: &ArrayRef, row: usize) -> Result<u64> {
    let v = i64::try_from(int_key(col, row)?).map_err(|_| out_of_range())?;
    Ok(v.cast_unsigned())
}

/// Appends the fewest big-endian bytes that hold `v` with its sign, as Java's
/// `BigInteger.toByteArray`: how many.
fn extend_fewest(out: &mut Vec<u8>, v: i128) -> usize {
    let same = if v < 0 { !v } else { v }.leading_zeros() as usize;
    // One bit of the sign stays.
    let skip = (same - 1) / 8;
    out.extend(v.to_be_bytes().iter().skip(skip));
    size_of::<i128>() - skip
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{
        BinaryViewArray, BooleanArray, Date32Array, Decimal64Array, Decimal128Array, Int8Array,
        Int16Array, Int32Array, Int64Array, ListArray, StringViewArray, StructArray,
        TimestampMicrosecondArray,
    };
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::Field;
    use krishiv_types::arrow::SPARK_TYPE_METADATA_KEY;

    use super::super::tests::check_picks;
    use super::super::{AggregateFunction, ModeAcc};
    use super::*;

    /// The rows of a series.
    const N: i32 = 300;

    /// The sizes of the groups of [`Case::grouped`].
    pub(in super::super) const SIZES: [u32; 15] =
        [1, 2, 3, 10, 30, 44, 45, 46, 60, 89, 90, 91, 127, 200, 300];

    /// What Spark 4.2.0 made of a series of [`N`] distinct values.
    pub(in super::super) struct Case {
        pub(in super::super) name: &'static str,
        /// `UnsafeRow.hashCode` or `UnsafeArrayData.hashCode` of the first.
        hashes: [i32; 3],
        /// The rows from which on a running window picks another, and which.
        changes: &'static [(u32, u32)],
        /// The pick of a `GROUP BY` over the first rows, as many as in
        /// [`SIZES`].
        grouped: [u32; 15],
        pub(in super::super) col: ArrayRef,
    }

    fn record(cols: Vec<ArrayRef>) -> ArrayRef {
        let fields = cols.iter().enumerate();
        let fields = fields.map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true));
        Arc::new(StructArray::new(fields.collect(), cols, None))
    }

    /// An array of `len` items a row.
    fn array(len: usize, items: ArrayRef) -> ArrayRef {
        let field = Arc::new(Field::new("element", items.data_type().clone(), true));
        let offsets = OffsetBuffer::from_lengths(vec![len; items.len() / len]);
        Arc::new(ListArray::new(field, offsets, items, None))
    }

    /// `len` items for each row.
    fn items<T>(len: usize, item: impl Fn(i32, usize) -> T + Copy) -> impl Iterator<Item = T> {
        (0..N).flat_map(move |i| (0..len).map(move |k| item(i, k)))
    }

    fn byte(i: i32) -> i8 {
        i8::try_from(i).unwrap()
    }

    fn wide(digits: u8, scale: i8, v: impl Iterator<Item = Option<i128>>) -> ArrayRef {
        let a: Decimal128Array = v.collect();
        Arc::new(a.with_precision_and_scale(digits, scale).unwrap())
    }

    fn long() -> ArrayRef {
        record(vec![Arc::new(Int64Array::from_iter_values(
            (0..N).map(i64::from),
        ))])
    }

    fn mixed() -> ArrayRef {
        let short = |i: i32| (i % 3 != 0).then(|| i16::try_from(i).unwrap());
        record(vec![
            Arc::new(Int32Array::from_iter_values((0..N).map(|i| i * 7))),
            Arc::new(StringViewArray::from_iter_values(
                (0..N).map(|i| format!("v{i}")),
            )),
            Arc::new((0..N).map(short).collect::<Int16Array>()),
        ])
    }

    fn arrl() -> ArrayRef {
        array(
            1,
            Arc::new(Int64Array::from_iter_values((0..N).map(i64::from))),
        )
    }

    fn arrb() -> ArrayRef {
        let item = |i, k| [Some(byte(i % 100)), None, Some(byte(i / 100))][k];
        array(3, Arc::new(items(3, item).collect::<Int8Array>()))
    }

    fn arrs() -> ArrayRef {
        let item = |i, k| (k == 0).then(|| format!("key-{i}"));
        array(2, Arc::new(items(2, item).collect::<StringViewArray>()))
    }

    fn dec() -> ArrayRef {
        let short = Decimal64Array::from_iter_values((0..N).map(|i| i64::from(i) * 100));
        record(vec![
            wide(38, 3, (0..N).map(|i| Some(i128::from(i) * 1_000_003_000))),
            Arc::new(short.with_precision_and_scale(10, 2).unwrap()),
            wide(
                30,
                1,
                (0..N).map(|i| (i % 2 != 0).then(|| i128::from(i) * -10)),
            ),
        ])
    }

    fn nest() -> ArrayRef {
        let ints: Int32Array = items(2, |i, k| (k == 0).then_some(i)).collect();
        let some = items(2, |_, k| k == 0).collect::<Vec<_>>();
        let fields = vec![Field::new("y", DataType::Int32, true)].into();
        let records = StructArray::new(fields, vec![Arc::new(ints)], Some(some.into()));
        record(vec![long(), array(2, Arc::new(records))])
    }

    fn misc() -> ArrayRef {
        let binary = (0..N).map(|i| format!("b{i}"));
        let seconds = (0..N).map(|i| i64::from(i) * 1_000_000);
        record(vec![
            Arc::new(BinaryViewArray::from_iter_values(binary)),
            Arc::new(TimestampMicrosecondArray::from_iter_values(seconds).with_timezone("UTC")),
            Arc::new(Date32Array::from_iter_values((0..N).map(|i| 18_262 + i))),
            Arc::new((0..N).map(|i| Some(i % 2 == 0)).collect::<BooleanArray>()),
            Arc::new(Int8Array::from_iter_values((0..N).map(|i| byte(i % 100)))),
        ])
    }

    fn arrd() -> ArrayRef {
        let item = |i, k| (k == 0).then(|| i128::from(i) * 1_000_003_000);
        array(2, wide(38, 3, items(2, item)))
    }

    fn arra() -> ArrayRef {
        // [[i], [1, NULL]]
        let ints: Int32Array = items(3, |i, k| [Some(i), Some(1), None][k]).collect();
        let field = Arc::new(Field::new("element", DataType::Int32, true));
        let offsets = OffsetBuffer::from_lengths(items(2, |_, k| [1, 2][k]));
        array(
            2,
            Arc::new(ListArray::new(field, offsets, Arc::new(ints), None)),
        )
    }

    pub(in super::super) fn cases() -> Vec<Case> {
        vec![
            Case {
                name: "long",
                hashes: [-300363099, 1465514398, 1340390384],
                changes: &[
                    (0, 0),
                    (1, 1),
                    (2, 2),
                    (3, 3),
                    (15, 15),
                    (24, 24),
                    (34, 34),
                    (35, 35),
                    (89, 52),
                ],
                grouped: [0, 1, 2, 3, 24, 35, 35, 35, 35, 35, 52, 52, 52, 52, 52],
                col: long(),
            },
            Case {
                name: "mixed",
                hashes: [2029469657, 1971974448, -1634991569],
                changes: &[
                    (0, 0),
                    (1, 1),
                    (3, 3),
                    (10, 10),
                    (15, 15),
                    (18, 18),
                    (44, 33),
                    (89, 19),
                    (107, 107),
                ],
                grouped: [0, 1, 1, 3, 18, 18, 33, 33, 33, 33, 19, 19, 107, 107, 107],
                col: mixed(),
            },
            Case {
                name: "arrl",
                hashes: [1959485056, 1644079693, -924852626],
                changes: &[
                    (0, 0),
                    (5, 5),
                    (6, 6),
                    (10, 10),
                    (20, 20),
                    (98, 98),
                    (179, 173),
                ],
                grouped: [0, 0, 0, 6, 20, 20, 20, 20, 20, 20, 20, 20, 98, 173, 173],
                col: arrl(),
            },
            Case {
                name: "arrb",
                hashes: [1085322644, -618049215, -1805671384],
                changes: &[(0, 0), (3, 3), (22, 22), (44, 33), (66, 66), (102, 102)],
                grouped: [0, 0, 0, 3, 22, 22, 33, 33, 33, 66, 66, 66, 102, 102, 102],
                col: arrb(),
            },
            Case {
                name: "arrs",
                hashes: [-848018853, 748550879, -1067846829],
                changes: &[
                    (0, 0),
                    (1, 1),
                    (2, 2),
                    (4, 4),
                    (15, 15),
                    (44, 8),
                    (89, 71),
                    (179, 56),
                    (191, 191),
                ],
                grouped: [0, 1, 2, 4, 15, 15, 8, 5, 25, 25, 71, 71, 71, 191, 191],
                col: arrs(),
            },
            Case {
                name: "dec",
                hashes: [-510221961, -1580198429, -1587998069],
                changes: &[
                    (0, 0),
                    (1, 1),
                    (2, 2),
                    (3, 3),
                    (89, 56),
                    (114, 114),
                    (179, 56),
                    (198, 198),
                ],
                grouped: [0, 1, 2, 3, 3, 3, 3, 3, 3, 84, 56, 56, 123, 198, 198],
                col: dec(),
            },
            Case {
                name: "nest",
                hashes: [-1821989788, 309080551, -579009759],
                changes: &[
                    (0, 0),
                    (1, 1),
                    (2, 2),
                    (12, 12),
                    (15, 15),
                    (44, 25),
                    (50, 50),
                    (87, 87),
                    (89, 88),
                    (90, 90),
                    (179, 144),
                    (256, 256),
                ],
                grouped: [0, 1, 2, 2, 15, 15, 25, 25, 50, 50, 88, 90, 90, 144, 144],
                col: nest(),
            },
            Case {
                name: "misc",
                hashes: [-1818183561, 564528241, 847085319],
                changes: &[(0, 0), (7, 7), (89, 20)],
                grouped: [0, 0, 0, 7, 7, 7, 7, 7, 7, 7, 20, 20, 20, 20, 20],
                col: misc(),
            },
            Case {
                name: "arrd",
                hashes: [1988862947, 1283951524, -907164],
                changes: &[
                    (0, 0),
                    (1, 1),
                    (6, 6),
                    (15, 15),
                    (44, 27),
                    (51, 51),
                    (54, 54),
                    (84, 84),
                    (89, 51),
                    (94, 94),
                    (179, 37),
                ],
                grouped: [0, 1, 1, 6, 15, 15, 27, 27, 54, 84, 51, 51, 13, 94, 94],
                col: arrd(),
            },
            Case {
                name: "arra",
                hashes: [617622607, 826016483, -1121096213],
                changes: &[(0, 0), (2, 2), (8, 8), (179, 37)],
                grouped: [0, 0, 2, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 37, 37],
                col: arra(),
            },
        ]
    }

    #[test]
    fn hashes_are_those_of_spark_s_binary_rows() {
        for Case {
            name, hashes, col, ..
        } in cases()
        {
            assert!(known(col.data_type()), "{name}");
            let mut bytes = vec![7; 9];
            for (row, want) in hashes.into_iter().enumerate() {
                assert_eq!(
                    hash(&col, row, &mut bytes).unwrap(),
                    want,
                    "{name}, row {row}"
                );
            }
        }
    }

    #[test]
    fn ties_of_structs_and_arrays_are_picked_as_spark_picks_them() {
        for case in cases() {
            let grouped: Vec<_> = SIZES.into_iter().zip(case.grouped).collect();
            check_picks(case.name, &case.col, case.changes, &grouped);
        }
    }

    /// Two equal values one of which is a slice with other offsets.
    #[test]
    fn a_row_is_no_longer_than_its_bound() {
        for Case { name, col, .. } in cases() {
            for col in [Arc::clone(&col), col.slice(7, 90)] {
                let lens = row_lens(col.as_ref());
                assert_eq!(lens.len(), col.len(), "{name}");
                let mut bytes = Vec::new();
                for (i, &len) in lens.iter().enumerate() {
                    hash(&col, i, &mut bytes).unwrap();
                    assert!(bytes.len() <= len, "{name} {i}: {} > {len}", bytes.len());
                }
            }
        }
        // Without a NULL or a wide decimal, to the byte.
        let long = "x".repeat(1001);
        let texts = ["", "a", "eight by", &long].map(Some);
        let texts: ArrayRef = Arc::new(StringViewArray::from_iter(texts));
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
        let list = |a: ArrayRef| {
            let offsets = OffsetBuffer::from_lengths([0, 3, 1]);
            let item = Arc::new(Field::new("element", a.data_type().clone(), true));
            Arc::new(ListArray::new(item, offsets, a, None)) as ArrayRef
        };
        let row = record(vec![texts, Arc::clone(&ints)]);
        for col in [Arc::clone(&row), list(row), list(ints)] {
            let mut bytes = Vec::new();
            for (i, len) in row_lens(col.as_ref()).into_iter().enumerate() {
                hash(&col, i, &mut bytes).unwrap();
                assert_eq!(bytes.len(), len, "{} {i}", col.data_type());
            }
        }
    }

    #[test]
    fn a_slice_hashes_as_its_values() {
        for Case {
            name, hashes, col, ..
        } in cases()
        {
            let got = hash(&col.slice(1, 2), 1, &mut Vec::new()).unwrap();
            assert_eq!(got, hashes[2], "{name}");
        }
    }

    #[test]
    fn types_whose_rows_are_not_written_are_not_known() {
        let list = |t| DataType::List(Arc::new(Field::new("element", t, true)));
        for t in [
            DataType::Int64,
            list(DataType::Time64(TimeUnit::Nanosecond)),
            list(DataType::Null),
        ] {
            assert!(!known(&t), "{t}");
        }
        // A collation is in the metadata of the field.
        for (t, plain) in [
            ("string collate UTF8_LCASE", false),
            ("string collate UTF8_BINARY", true),
        ] {
            let tag = (SPARK_TYPE_METADATA_KEY.to_owned(), t.to_owned());
            let item =
                Field::new("x", DataType::Utf8View, true).with_metadata(HashMap::from([tag]));
            assert_eq!(known(&DataType::List(Arc::new(item.clone()))), plain, "{t}");
            assert_eq!(known(&DataType::Struct(vec![item].into())), plain, "{t}");
        }
        // Nor is a nested floating point: its zeros and NaNs are not
        // normalized, so the accumulator refuses it.
        for t in [list(DataType::Float32), list(list(DataType::Float64))] {
            assert!(!known(&t), "{t}");
            assert!(ModeAcc::new(t, &AggregateFunction::Mode).is_err());
        }
    }
}
