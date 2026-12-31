// SPDX-License-Identifier: Apache-2.0
//! Sort keys along a space-filling curve: the Z-order and the Hilbert curve over byte strings.
//!
//! Every column becomes a [`KeyColumn`], a fixed number of bytes per row whose unsigned byte
//! order is the column's order. [`zorder`] interleaves the bits of the columns, the most
//! significant first; [`hilbert`] first maps the point to its place on the Hilbert curve. Either
//! gives one byte string per row, compared as unsigned bytes.
//!
//! The encodings are those of Apache Iceberg 1.12.0's `ZOrderByteUtils` and `HilbertByteUtils`,
//! because files clustered by either engine must interleave alike.

use std::collections::TryReserveError;

/// The bytes of a number's key.
pub const NUMBER_BYTES: usize = 8;

/// A column as fixed-width keys, one after the other. A row starts out as all zero bytes, the
/// key of NULL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyColumn {
    width: usize,
    rows: usize,
    bytes: Vec<u8>,
}

impl KeyColumn {
    /// `rows` keys of `width` bytes, all zero.
    ///
    /// # Errors
    /// The keys do not fit in memory.
    pub fn zeroed(rows: usize, width: usize) -> Result<Self, TryReserveError> {
        let len = rows.saturating_mul(width);
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(len)?;
        bytes.resize(len, 0);
        Ok(Self { width, rows, bytes })
    }

    /// The bytes of one key.
    #[must_use]
    pub const fn width(&self) -> usize {
        self.width
    }

    /// The number of keys.
    #[must_use]
    pub const fn rows(&self) -> usize {
        self.rows
    }

    /// The keys, first to last.
    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        // A width of 0 has no bytes to chunk: its keys are one empty slice per row.
        let empty = if self.width == 0 { self.rows } else { 0 };
        self.bytes
            .chunks_exact(self.width.max(1))
            .chain(std::iter::repeat_n(<&[u8]>::default(), empty))
    }

    /// The keys to fill in, first to last.
    pub fn keys_mut(&mut self) -> impl Iterator<Item = &mut [u8]> {
        let empty = if self.width == 0 { self.rows } else { 0 };
        self.bytes
            .chunks_exact_mut(self.width.max(1))
            .chain(std::iter::repeat_with(<&mut [u8]>::default).take(empty))
    }

    /// The keys as one run of bytes.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

/// The key of an integer: big-endian with the sign bit flipped.
#[must_use]
pub const fn integer_key(value: i64) -> [u8; NUMBER_BYTES] {
    (value ^ i64::MIN).to_be_bytes()
}

/// The key of a double. `-0.0` sorts before `0.0`; every NaN has the one key, after infinity.
#[must_use]
pub const fn double_key(value: f64) -> [u8; NUMBER_BYTES] {
    // Java's `doubleToLongBits` has a single NaN.
    let bits = if value.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        value.to_bits().cast_signed()
    };
    (bits ^ ((bits >> 63) | i64::MIN)).to_be_bytes()
}

/// The key of a boolean: only the first byte is set, for `true`.
#[must_use]
pub const fn boolean_key(value: bool) -> [u8; NUMBER_BYTES] {
    [if value { 0x81 } else { 0 }, 0, 0, 0, 0, 0, 0, 0]
}

/// Writes the first bytes of `value` that fit into the zeroed `key`.
pub fn binary_key(value: &[u8], key: &mut [u8]) {
    for (to, from) in key.iter_mut().zip(value) {
        *to = *from;
    }
}

/// Writes the first whole characters of `value` that fit into the zeroed `key`.
pub fn string_key(value: &str, key: &mut [u8]) {
    let end = value.floor_char_boundary(key.len());
    binary_key(value.as_bytes().get(..end).unwrap_or_default(), key);
}

/// Byte positions at which the same columns have key bytes left.
struct Turn {
    bytes: std::ops::Range<usize>,
    columns: Vec<usize>,
}

/// The columns that take part at each byte position of an interleaved key of `width` bytes, from
/// the first: one entry per distinct width, however wide the keys are, and none past the end of
/// the key. A turn fills at least one byte of the key for each column it names, so all but the
/// last together name at most `width` columns.
fn turns(widths: &[usize], width: usize) -> Vec<Turn> {
    let mut ends: Vec<usize> = widths.iter().copied().filter(|width| *width > 0).collect();
    ends.sort_unstable();
    ends.dedup();
    let mut turns = Vec::new();
    let (mut start, mut left) = (0, width);
    for end in ends {
        if left == 0 {
            break;
        }
        let bytes = std::mem::replace(&mut start, end)..end;
        let columns: Vec<usize> = (0..widths.len())
            .filter(|column| widths.get(*column).is_some_and(|width| *width >= end))
            .collect();
        left = left.saturating_sub(bytes.len().saturating_mul(columns.len()));
        turns.push(Turn { bytes, columns });
    }
    turns
}

/// Writes the bits of `row` (one key per column) in turn to the zeroed `key`, the most
/// significant first, until it is full.
fn interleave(turns: &[Turn], row: &[impl AsRef<[u8]>], key: &mut [u8]) {
    let mut to = key.iter_mut();
    let (mut bits, mut filled) = (0u8, 0u8);
    for turn in turns {
        for byte in turn.bytes.clone() {
            for shift in (0u8..8).rev() {
                for column in &turn.columns {
                    let from = row
                        .get(*column)
                        .and_then(|key| key.as_ref().get(byte))
                        .copied()
                        .unwrap_or(0);
                    bits = (bits << 1) | ((from >> shift) & 1);
                    filled = filled.saturating_add(1);
                    if filled == 8 {
                        let Some(to) = to.next() else {
                            return;
                        };
                        *to = bits;
                        (bits, filled) = (0, 0);
                    }
                }
            }
        }
    }
}

/// The Z-order keys of the rows of `columns`: the bits of the columns in turn, a column whose
/// bytes are used up being left out, cut to `max_width` bytes.
///
/// The columns have one number of rows; with different ones the shortest counts.
///
/// # Errors
/// The keys do not fit in memory.
pub fn zorder(columns: &[KeyColumn], max_width: usize) -> Result<KeyColumn, TryReserveError> {
    let widths: Vec<usize> = columns.iter().map(KeyColumn::width).collect();
    let width = widths.iter().fold(0, |sum: usize, width| {
        sum.saturating_add(*width).min(max_width)
    });
    let rows = columns.iter().map(KeyColumn::rows).min().unwrap_or(0);
    let mut out = KeyColumn::zeroed(rows, width)?;
    if rows == 0 {
        return Ok(out);
    }
    let turns = turns(&widths, width);
    let mut keys: Vec<_> = columns.iter().map(KeyColumn::keys).collect();
    let mut row = Vec::with_capacity(columns.len());
    for key in out.keys_mut() {
        row.clear();
        // A column of width 0 has no keys and takes no turn.
        row.extend(keys.iter_mut().map(|keys| keys.next().unwrap_or_default()));
        interleave(&turns, &row, key);
    }
    Ok(out)
}

/// Turns a point of 64-bit coordinates into its place on the Hilbert curve, as the "transposed"
/// index of J. Skilling, *Programming the Hilbert curve* (AIP 2004).
fn hilbert_transpose(axes: &mut [u64]) {
    let Some((first, rest)) = axes.split_first_mut() else {
        return;
    };
    for shift in (1..u64::BITS).rev() {
        let bit = 1u64 << shift;
        let below = bit.wrapping_sub(1);
        // For the first axis the exchange of bits is one with itself.
        if *first & bit != 0 {
            *first ^= below;
        }
        for axis in &mut *rest {
            if *axis & bit != 0 {
                *first ^= below;
            } else {
                let swap = (*first ^ *axis) & below;
                *first ^= swap;
                *axis ^= swap;
            }
        }
    }
    let mut last = *first;
    for axis in &mut *rest {
        *axis ^= last;
        last = *axis;
    }
    let mut adjust = 0;
    for shift in (1..u64::BITS).rev() {
        let bit = 1u64 << shift;
        if last & bit != 0 {
            adjust ^= bit.wrapping_sub(1);
        }
    }
    *first ^= adjust;
    for axis in rest {
        *axis ^= adjust;
    }
}

/// The Hilbert keys of the rows of `columns`, whose keys are [`NUMBER_BYTES`] wide (a wider one
/// is cut, a shorter one is filled with zeros).
///
/// The columns have one number of rows; with different ones the shortest counts.
///
/// # Errors
/// The keys do not fit in memory.
pub fn hilbert(columns: &[KeyColumn]) -> Result<KeyColumn, TryReserveError> {
    let widths = vec![NUMBER_BYTES; columns.len()];
    let width = columns.len().saturating_mul(NUMBER_BYTES);
    let rows = columns.iter().map(KeyColumn::rows).min().unwrap_or(0);
    let mut out = KeyColumn::zeroed(rows, width)?;
    if rows == 0 {
        return Ok(out);
    }
    let turns = turns(&widths, width);
    let mut keys: Vec<_> = columns.iter().map(KeyColumn::keys).collect();
    let mut axes = Vec::with_capacity(columns.len());
    let mut bytes: Vec<[u8; NUMBER_BYTES]> = Vec::with_capacity(columns.len());
    for key in out.keys_mut() {
        axes.clear();
        axes.extend(keys.iter_mut().map(|keys| {
            let mut axis = [0; NUMBER_BYTES];
            binary_key(keys.next().unwrap_or_default(), &mut axis);
            u64::from_be_bytes(axis)
        }));
        hilbert_transpose(&mut axes);
        bytes.clear();
        bytes.extend(axes.iter().map(|axis| axis.to_be_bytes()));
        interleave(&turns, &bytes, key);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn column(keys: &[&[u8]]) -> KeyColumn {
        let mut column = KeyColumn::zeroed(keys.len(), keys[0].len()).unwrap();
        for (to, from) in column.keys_mut().zip(keys) {
            to.copy_from_slice(from);
        }
        column
    }

    fn grid_point(bits: u32, x: u64, y: u64) -> Vec<u64> {
        let shift = u64::BITS.wrapping_sub(bits);
        vec![x << shift, y << shift]
    }

    #[test]
    fn keys_of_no_width_are_one_empty_key_a_row() {
        let columns = [KeyColumn::zeroed(2, NUMBER_BYTES).unwrap()];
        let mut keys = zorder(&columns, 0).unwrap();
        assert_eq!(keys.keys().collect::<Vec<_>>(), [b"", b""]);
        assert_eq!(keys.keys_mut().count(), 2);
    }

    #[test]
    fn bits_are_taken_in_turn_and_a_used_up_column_is_left_out() {
        let (a, b) = (column(&[&[0xff, 0xff, 0xff]]), column(&[&[0x00]]));
        let key = zorder(&[a.clone(), b.clone()], usize::MAX).unwrap();
        assert_eq!(key.width(), 4);
        assert_eq!(key.into_bytes(), [0b1010_1010, 0b1010_1010, 0xff, 0xff]);
        let key = zorder(&[b, a], 3).unwrap();
        assert_eq!(key.into_bytes(), [0b0101_0101, 0b0101_0101, 0xff]);
    }

    /// What says whose bit comes next does not grow with the keys.
    #[test]
    fn wide_keys_take_as_many_turns_as_there_are_widths() {
        let turns = turns(&[1 << 20, NUMBER_BYTES, 0, 1 << 20], usize::MAX);
        let turns: Vec<_> = turns.into_iter().map(|t| (t.bytes, t.columns)).collect();
        assert_eq!(turns, [(0..8, vec![0, 1, 3]), (8..1 << 20, vec![0, 3])]);
    }

    /// Many columns of different widths, cut to a short key, take only the turns that fill it.
    #[test]
    fn turns_end_with_the_key() {
        let widths: Vec<usize> = (1..=100).collect();
        assert_eq!(turns(&widths, 0).len(), 0);
        assert_eq!(turns(&widths, 1).len(), 1);
        assert_eq!(turns(&widths, 100).len(), 1);
        let two = turns(&widths, 101);
        assert_eq!(two.len(), 2);
        assert_eq!(two[1].columns.len(), 99);
        assert_eq!(turns(&widths, usize::MAX).len(), 100);

        // The cut key is the start of the whole one.
        let columns: Vec<KeyColumn> = (1..=9u8)
            .map(|width| column(&[&vec![0x5a ^ width; usize::from(width)]]))
            .collect();
        let whole = zorder(&columns, usize::MAX).unwrap().into_bytes();
        assert_eq!(whole.len(), 45);
        for width in 0..=whole.len() {
            let cut = zorder(&columns, width).unwrap().into_bytes();
            assert_eq!(cut, whole[..width], "{width}");
        }
    }

    #[test]
    fn keys_of_values() {
        assert_eq!(integer_key(0), [0x80, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(integer_key(-1), [0x7f, 255, 255, 255, 255, 255, 255, 255]);
        assert_eq!(double_key(-f64::NAN), double_key(f64::NAN));
        assert_eq!(boolean_key(true)[0], 0x81);
        let mut key = [0; 4];
        string_key("ab\u{20ac}", &mut key);
        assert_eq!(&key, b"ab\0\0");
        let mut key = [0; 5];
        string_key("ab\u{20ac}c", &mut key);
        assert_eq!(&key, "ab\u{20ac}".as_bytes());
    }

    /// Neighbours on the curve are neighbours in the plane, and every cell is met once.
    #[test]
    fn the_hilbert_curve_visits_every_cell_by_single_steps() {
        const BITS: u32 = 4;
        let side = 1u64 << BITS;
        let cells: Vec<(u64, u64)> = (0..side)
            .flat_map(|x| (0..side).map(move |y| (x, y)))
            .collect();
        let axis = |of: fn(&Vec<u64>) -> u64| {
            let keys: Vec<[u8; 8]> = cells
                .iter()
                .map(|&(x, y)| of(&grid_point(BITS, x, y)).to_be_bytes())
                .collect();
            column(&keys.iter().map(<[u8; 8]>::as_slice).collect::<Vec<_>>())
        };
        let keys = hilbert(&[axis(|p| p[0]), axis(|p| p[1])]).unwrap();
        let mut order: Vec<(&[u8], (u64, u64))> = keys.keys().zip(cells.iter().copied()).collect();
        order.sort_unstable();
        assert_eq!(order.len(), 256);
        for pair in order.windows(2) {
            let ((_, (x, y)), (_, (u, v))) = (pair[0], pair[1]);
            assert_eq!(x.abs_diff(u) + y.abs_diff(v), 1, "({x},{y}) to ({u},{v})");
        }
    }

    #[test]
    fn no_rows_and_no_columns() {
        assert_eq!(zorder(&[], 8).unwrap().rows(), 0);
        assert_eq!(
            hilbert(&[KeyColumn::zeroed(0, 8).unwrap()])
                .unwrap()
                .into_bytes(),
            [0u8; 0]
        );
        assert!(KeyColumn::zeroed(usize::MAX, 2).is_err());
    }

    proptest! {
        // Miri's isolation refuses the `getcwd` of failure persistence.
        #![proptest_config(ProptestConfig {
            cases: if cfg!(miri) { 2 } else { 256 },
            failure_persistence: None,
            ..ProptestConfig::default()
        })]

        #[test]
        fn integers_keep_their_order(a: i64, b: i64) {
            prop_assert_eq!(a.cmp(&b), integer_key(a).cmp(&integer_key(b)));
        }

        #[test]
        fn doubles_keep_their_order(a: f64, b: f64) {
            if !a.is_nan() && !b.is_nan() {
                prop_assert_eq!(a.total_cmp(&b), double_key(a).cmp(&double_key(b)));
            }
        }

        #[test]
        fn one_column_keeps_its_order_on_both_curves(a: i64, b: i64) {
            let one = column(&[&integer_key(a), &integer_key(b)]);
            for keys in [zorder(std::slice::from_ref(&one), usize::MAX).unwrap(), hilbert(std::slice::from_ref(&one)).unwrap()] {
                let keys: Vec<&[u8]> = keys.keys().collect();
                prop_assert_eq!(a.cmp(&b), keys[0].cmp(keys[1]));
            }
        }
    }
}
