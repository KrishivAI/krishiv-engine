// SPDX-License-Identifier: Apache-2.0
//! The space-filling curves `ZORDER BY` and liquid clustering sort rows along.
//!
//! A row's columns are first turned into range ids (`0..ranges`, null as `0`); the curve maps the
//! ids to one key, and rows with near keys are near in every column. Keys are byte strings that
//! sort as the curve runs.
//!
//! The rules are delta-spark 4.4.1's (`MultiDimClustering`, `InterleaveBits`, `HilbertIndex`).
//! Its Hilbert key is a `long` when it fits one; the same number in big-endian bytes sorts alike,
//! so one form serves here.

use std::collections::HashMap;

/// The most columns a Hilbert curve takes.
const MAX_HILBERT_COLUMNS: usize = 9;

/// A curve over a fixed number of columns.
#[derive(Clone, Debug)]
pub(crate) enum Curve {
    /// Bits of the ids interleaved.
    ZOrder,
    /// A Hilbert curve.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "liquid clustered tables are refused for now")
    )]
    Hilbert(Hilbert),
}

impl Curve {
    /// The curve liquid clustering uses for `columns` columns of ids below `ranges`: z-order for
    /// one column, Hilbert above; `None` for more columns than Hilbert takes.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "liquid clustered tables are refused for now")
    )]
    pub(crate) fn clustering(columns: usize, ranges: u32) -> Option<Self> {
        match columns {
            0 | 1 => Some(Self::ZOrder),
            2..=MAX_HILBERT_COLUMNS => Some(Self::Hilbert(Hilbert::new(columns, ranges))),
            _ => None,
        }
    }

    /// Appends the key of the row with these range ids, one per column, to `out`.
    pub(crate) fn key(&self, ids: &[u32], out: &mut Vec<u8>) {
        match self {
            Self::ZOrder => interleave_bits(ids, out),
            Self::Hilbert(h) => h.key(ids, out),
        }
    }
}

/// Packs bits, most significant first, behind the zero bits that right-align `len` of them.
struct BitWriter<'a> {
    out: &'a mut Vec<u8>,
    byte: u8,
    filled: usize,
}

impl<'a> BitWriter<'a> {
    fn new(out: &'a mut Vec<u8>, len: usize) -> Self {
        Self {
            out,
            byte: 0,
            filled: (8 - len % 8) % 8,
        }
    }

    fn push(&mut self, bit: bool) {
        self.byte = (self.byte << 1) | u8::from(bit);
        self.filled += 1;
        if self.filled == 8 {
            self.out.push(self.byte);
            self.byte = 0;
            self.filled = 0;
        }
    }
}

/// Spark's `interleave_bits`: from the highest bit down, that bit of each id in turn.
fn interleave_bits(ids: &[u32], out: &mut Vec<u8>) {
    let mut bits = BitWriter::new(out, ids.len() * 32);
    for bit in (0..u32::BITS).rev() {
        for id in ids {
            bits.push((id >> bit) & 1 == 1);
        }
    }
}

/// One step of the curve's walk: the digit of the key, and the state of the next step.
#[derive(Debug, Clone, Copy, Default)]
struct Step {
    digit: usize,
    next: usize,
}

/// A Hilbert curve over `columns` dimensions of `bits` bits each.
#[derive(Clone, Debug)]
pub(crate) struct Hilbert {
    columns: usize,
    bits: u32,
    /// `2^columns` steps per state, by the point's bits (first column highest).
    steps: Vec<Step>,
}

impl Hilbert {
    fn new(columns: usize, ranges: u32) -> Self {
        Self {
            columns,
            // Spark's `numberOfTrailingZeros(highestOneBit(ranges)) + 1`.
            bits: u32::BITS - ranges.leading_zeros(),
            steps: states(columns),
        }
    }

    fn key(&self, ids: &[u32], out: &mut Vec<u8>) {
        let mut writer = BitWriter::new(out, self.columns * self.bits as usize);
        let mut state = 0;
        for bit in (0..self.bits).rev() {
            let point = ids
                .iter()
                .fold(0, |p, id| (p << 1) | usize::from((id >> bit) & 1 == 1));
            let step = self
                .steps
                .get((state << self.columns) + point)
                .copied()
                .unwrap_or_default();
            for b in (0..self.columns).rev() {
                writer.push((step.digit >> b) & 1 == 1);
            }
            state = step.next;
        }
    }
}

/// How a state's cell order differs from the first state's: a rotation and a reflection of the
/// axes (`HilbertMatrix`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Orientation {
    flip: usize,
    turn: usize,
}

/// `value`, `n` bits wide, rotated left by `by` (below `n`).
fn rotate_left(n: usize, value: usize, by: usize) -> usize {
    ((value << by) | (value >> (n - by))) & ((1 << n) - 1)
}

impl Orientation {
    fn apply(self, n: usize, point: usize) -> usize {
        rotate_left(n, point ^ self.flip, self.turn)
    }

    /// `self` seen from within `outer`.
    fn within(self, n: usize, outer: Self) -> Self {
        Self {
            flip: rotate_left(n, self.flip, (n - outer.turn) % n) ^ outer.flip,
            turn: (self.turn + outer.turn) % n,
        }
    }
}

/// The entry and exit corners of the cells, two per cell (`getX2GrayCodes`).
fn corners(n: usize) -> Vec<usize> {
    let mut codes = vec![0, 1, 0, 1];
    for dim in 2..=n {
        let mask = 1 << (dim - 1);
        if let [.., before, last] = codes.as_mut_slice() {
            *last = *before + mask;
        }
        let mirrored: Vec<usize> = codes.iter().rev().map(|c| c ^ mask).collect();
        codes.extend(mirrored);
    }
    codes
}

/// The steps of every state of the `n`-dimensional curve, state after state.
fn states(n: usize) -> Vec<Step> {
    // The first state: the cells in the curve's order, each with the orientation inside it.
    let cells: Vec<(usize, Orientation)> = corners(n)
        .as_chunks::<2>()
        .0
        .iter()
        .enumerate()
        .map(|(y, pair)| {
            let [entry, exit] = *pair;
            let axis = (entry ^ exit).trailing_zeros() as usize;
            let orientation = Orientation {
                flip: entry,
                turn: (2 * n - 1 - axis) % n,
            };
            (y ^ (y >> 1), orientation)
        })
        .collect();

    // The cells by where they lie.
    let mut at = vec![(0, Orientation { flip: 0, turn: 0 }); cells.len()];
    for (digit, (point, inner)) in cells.into_iter().enumerate() {
        if let Some(slot) = at.get_mut(point) {
            *slot = (digit, inner);
        }
    }

    let first = Orientation { flip: 0, turn: 0 };
    let mut known = vec![first];
    let mut numbers = HashMap::from([(first, 0)]);
    let mut steps = Vec::new();
    let mut state = 0;
    while let Some(outer) = known.get(state).copied() {
        let base = steps.len();
        steps.resize(base + (1 << n), Step::default());
        for (point, slot) in steps.iter_mut().skip(base).enumerate() {
            let Some((digit, inner)) = at.get(outer.apply(n, point)).copied() else {
                continue;
            };
            let orientation = inner.within(n, outer);
            let next = *numbers.entry(orientation).or_insert_with(|| {
                known.push(orientation);
                known.len() - 1
            });
            *slot = Step { digit, next };
        }
        state += 1;
    }
    steps
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(curve: &Curve, ids: &[u32]) -> Vec<u8> {
        let mut out = Vec::new();
        curve.key(ids, &mut out);
        out
    }

    #[test]
    fn z_order_takes_a_bit_of_each_column_in_turn() {
        assert_eq!(key(&Curve::ZOrder, &[1]), [0, 0, 0, 1]);
        assert_eq!(key(&Curve::ZOrder, &[1, 0]), [0, 0, 0, 0, 0, 0, 0, 0b10]);
        assert_eq!(
            key(&Curve::ZOrder, &[0b11, 0b01]),
            [0, 0, 0, 0, 0, 0, 0, 0b1011]
        );
        assert_eq!(key(&Curve::ZOrder, &[u32::MAX, 0]), [0b1010_1010; 8]);
        assert_eq!(key(&Curve::ZOrder, &[0, 0, 1]).len(), 12);
    }

    #[test]
    fn clustering_picks_the_curve_by_the_column_count() {
        assert!(matches!(Curve::clustering(1, 1000), Some(Curve::ZOrder)));
        for n in 2..=9 {
            let Some(Curve::Hilbert(h)) = Curve::clustering(n, 1000) else {
                panic!("{n} columns");
            };
            assert_eq!((h.columns, h.bits), (n, 10));
        }
        assert!(Curve::clustering(10, 1000).is_none());
    }

    /// `HilbertIndexSuite`: every point has its own key, and neighbours on the curve are
    /// neighbours in space.
    #[test]
    fn a_hilbert_curve_is_continuous_and_one_to_one() {
        for (n, bits) in [
            (2_usize, 7_u32),
            (3, 4),
            (4, 3),
            (5, 2),
            (6, 2),
            (7, 2),
            (8, 1),
            (9, 1),
        ] {
            let curve = Curve::Hilbert(Hilbert::new(n, (1 << bits) - 1));
            let total = 1_usize << (n * bits as usize);
            let mut points: Vec<Option<Vec<u32>>> = vec![None; total];
            for p in 0..total {
                let ids: Vec<u32> = (0..n)
                    .map(|c| u32::try_from((p >> (c * bits as usize)) & ((1 << bits) - 1)).unwrap())
                    .collect();
                let k = key(&curve, &ids);
                assert_eq!(k.len(), (n * bits as usize).div_ceil(8));
                let k = k.iter().fold(0_usize, |a, b| (a << 8) | usize::from(*b));
                assert!(
                    points[k].replace(ids).is_none(),
                    "{n} columns: key {k} twice"
                );
            }
            assert_eq!(points[0], Some(vec![0; n]));
            for pair in points.windows(2) {
                let (Some(a), Some(b)) = (&pair[0], &pair[1]) else {
                    panic!("{n} columns: a key without a point");
                };
                let distance: u32 = a.iter().zip(b).map(|(a, b)| a.abs_diff(*b)).sum();
                assert_eq!(distance, 1, "{n} columns: {a:?} to {b:?}");
            }
        }
    }
}
