// SPDX-License-Identifier: Apache-2.0
//! Spark's count-min sketch (`org.apache.spark.util.sketch.CountMinSketchImpl`), byte for byte: the sizing from
//! `eps` and `confidence`, the row hashes, and the version 1 serialization `count_min_sketch` returns.
//!
//! A sketch is `depth` rows of `width` counters. The counters and their total live with the caller (an aggregate
//! keeps one flat buffer for all its groups); [`Shape`] holds what every sketch of one aggregate shares.
//! Integers are placed by a universal hash with per-row coefficients drawn from `java.util.Random(seed)`,
//! strings and binaries by two Murmur3 hashes. All counter arithmetic wraps, as Java's `long` does.
//!
//! The serialized form, big-endian: version `1` (`int`), total count (`long`), depth (`int`), width (`int`),
//! the `depth` coefficients (`long`s), then the counters row by row (`long`s).

use krishiv_kernels::hash::murmur3_bytes;

/// The version number a serialized sketch starts with (`CountMinSketch.Version.V1`).
const VERSION: i32 = 1;

/// The bytes before the coefficients: version, total count, depth and width.
const HEADER: usize = 4 + 8 + 4 + 4;

/// The most bytes of per-row hash coefficients a shape holds: a plan (possibly decoded) naming more rows is
/// refused before anything is allocated. A depth from a confidence is at most about 60, so this is never reached
/// by a planned call.
pub const MAX_COEFFICIENT_BYTES: usize = 1 << 20;

/// The number of counter rows for a `confidence` in `(0, 1)`: `ceil(-log1p(-confidence) / ln 2)`, with Java's
/// cast (a NaN gives 0).
#[must_use]
pub fn depth(confidence: f64) -> u32 {
    java_int((-(-confidence).ln_1p() / std::f64::consts::LN_2).ceil())
}

/// The number of counters a row for a positive `eps`: `ceil(2 / eps)`, with Java's cast (an infinite or NaN
/// `eps` gives 0, a tiny one saturates).
#[must_use]
pub fn width(eps: f64) -> u32 {
    java_int((2.0 / eps).ceil())
}

/// Java's `(int)` of a non-negative `double`: NaN is 0 and large values saturate at `Integer.MAX_VALUE`.
fn java_int(v: f64) -> u32 {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a saturating float cast is Java's `(int)`"
    )]
    let i = v as i32;
    u32::try_from(i).unwrap_or(0)
}

/// The serialized length of a sketch of this size, `None` when it does not fit the 2 GiB a `binary` value holds.
#[must_use]
pub fn serialized_len(depth: u32, width: u32) -> Option<usize> {
    let depth = u64::from(depth);
    let cells = depth.checked_mul(u64::from(width))?;
    let bytes = cells
        .checked_add(depth)?
        .checked_mul(8)?
        .checked_add(HEADER as u64)?;
    i32::try_from(bytes).ok()?;
    usize::try_from(bytes).ok()
}

/// `java.util.Random`, as far as `nextInt(Integer.MAX_VALUE)`.
struct JavaRandom(u64);

impl JavaRandom {
    const MULTIPLIER: u64 = 0x5_DEEC_E66D;
    const MASK: u64 = (1 << 48) - 1;

    fn new(seed: i32) -> Self {
        Self((i64::from(seed).cast_unsigned() ^ Self::MULTIPLIER) & Self::MASK)
    }

    /// `nextInt(Integer.MAX_VALUE)`: 31 random bits, drawn again in the one case (`2^31 - 1`) Java rejects.
    fn next_below_int_max(&mut self) -> i64 {
        loop {
            self.0 = self.0.wrapping_mul(Self::MULTIPLIER).wrapping_add(0xB) & Self::MASK;
            let bits = (self.0 >> 17).cast_signed();
            if bits < i64::from(i32::MAX) {
                return bits;
            }
        }
    }
}

/// What the sketches of one aggregate share: their size and the per-row hash coefficients.
#[derive(Debug, Clone)]
pub struct Shape {
    width: u32,
    coefficients: Vec<i64>,
}

impl Shape {
    /// The shape of `depth` rows of `width` counters, hashed with `seed`; `None` when the coefficients of that
    /// many rows would exceed [`MAX_COEFFICIENT_BYTES`] (nothing is allocated then).
    #[must_use]
    pub fn new(depth: u32, width: u32, seed: i32) -> Option<Self> {
        if (depth as usize).saturating_mul(size_of::<i64>()) > MAX_COEFFICIENT_BYTES {
            return None;
        }
        let mut random = JavaRandom::new(seed);
        Some(Self {
            width,
            coefficients: (0..depth).map(|_| random.next_below_int_max()).collect(),
        })
    }

    /// The number of rows (hash coefficients) of the sketch.
    #[must_use]
    pub fn depth(&self) -> usize {
        self.coefficients.len()
    }

    /// The number of counters of one sketch.
    #[must_use]
    pub fn cells(&self) -> usize {
        self.coefficients.len().saturating_mul(self.width as usize)
    }

    /// Whether the rows have no counter to place a value in (an infinite or NaN `eps`): Spark fails such a
    /// sketch with a division by zero at the first value.
    #[must_use]
    pub fn has_empty_rows(&self) -> bool {
        self.width == 0 && !self.coefficients.is_empty()
    }

    /// Counts one integer into `counters` (a sketch of this shape): `addLong`.
    pub fn add_long(&self, counters: &mut [i64], item: i64) {
        let width = i64::from(self.width);
        for (row, &a) in counters
            .chunks_exact_mut((self.width as usize).max(1))
            .zip(&self.coefficients)
        {
            let mut hash = a.wrapping_mul(item);
            hash = hash.wrapping_add(hash >> 32);
            hash &= i64::from(i32::MAX);
            // `hash` is non-negative and a chunk exists only when `width > 0`.
            if let Some(c) = usize::try_from(hash % width.max(1))
                .ok()
                .and_then(|at| row.get_mut(at))
            {
                *c = c.wrapping_add(1);
            }
        }
    }

    /// Counts one string or binary into `counters`: `addBinary`.
    pub fn add_bytes(&self, counters: &mut [i64], item: &[u8]) {
        let first = murmur3_bytes(item, 0);
        let second = murmur3_bytes(item, first);
        let mut combined = first;
        for row in counters
            .chunks_exact_mut((self.width as usize).max(1))
            .take(self.coefficients.len())
        {
            // `h1 + i * h2` in Java's `int`. Spark takes `Math.abs` of the remainder, which equals the
            // remainder of the magnitude for every `int`, `Integer.MIN_VALUE` included.
            let at = combined.unsigned_abs() % self.width.max(1);
            if let Some(c) = row.get_mut(at as usize) {
                *c = c.wrapping_add(1);
            }
            combined = combined.wrapping_add(second);
        }
    }

    /// The bytes of one serialized sketch of this shape.
    #[must_use]
    pub fn serialized_bytes(&self) -> usize {
        self.cells()
            .saturating_add(self.coefficients.len())
            .saturating_mul(8)
            .saturating_add(HEADER)
    }

    /// Appends the serialized sketch of `total` values counted in `counters` to `out`; without `counters` they are
    /// all zero, and no vector of them is needed.
    pub fn serialize_into(&self, total: i64, counters: Option<&[i64]>, out: &mut Vec<u8>) {
        out.extend_from_slice(&VERSION.to_be_bytes());
        out.extend_from_slice(&total.to_be_bytes());
        // A depth is at most `i32::MAX` (`java_int`).
        let depth = u32::try_from(self.coefficients.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&depth.to_be_bytes());
        out.extend_from_slice(&self.width.to_be_bytes());
        for v in &self.coefficients {
            out.extend_from_slice(&v.to_be_bytes());
        }
        match counters {
            Some(counters) => {
                for v in counters {
                    out.extend_from_slice(&v.to_be_bytes());
                }
            }
            None => out.resize(out.len().saturating_add(self.cells().saturating_mul(8)), 0),
        }
    }

    /// Reads the serialized sketch `bytes`; `None` when it is not a sketch of this shape. Nothing is allocated.
    #[must_use]
    pub fn read<'a>(&self, bytes: &'a [u8]) -> Option<Serialized<'a>> {
        if bytes.len() != self.serialized_bytes() {
            return None;
        }
        // Everything but the total count (bytes 4 to 12) must match: version, depth, width, coefficients.
        let depth = u32::try_from(self.coefficients.len()).unwrap_or(u32::MAX);
        let header_ok = bytes.get(..4) == Some(&VERSION.to_be_bytes()[..])
            && bytes.get(12..16) == Some(&depth.to_be_bytes()[..])
            && bytes.get(16..20) == Some(&self.width.to_be_bytes()[..]);
        if !header_ok {
            return None;
        }
        let total = i64::from_be_bytes(bytes.get(4..12)?.try_into().ok()?);
        let (values, _) = bytes.get(HEADER..)?.as_chunks::<8>();
        let (theirs, counters) = values.split_at_checked(self.coefficients.len())?;
        let same = theirs
            .iter()
            .zip(&self.coefficients)
            .all(|(b, c)| b == &c.to_be_bytes());
        same.then_some(Serialized { total, counters })
    }
}

/// A serialized sketch whose shape was checked ([`Shape::read`]).
#[derive(Debug, Clone, Copy)]
pub struct Serialized<'a> {
    total: i64,
    counters: &'a [[u8; 8]],
}

impl Serialized<'_> {
    /// Whether this is the sketch of no value: adding it changes nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.total == 0 && self.counters.iter().all(|c| c == &[0; 8])
    }

    /// Adds this sketch into `total` and `counters`, a sketch of the same shape (`mergeInPlace`).
    pub fn add_to(&self, total: &mut i64, counters: &mut [i64]) {
        *total = total.wrapping_add(self.total);
        for (c, b) in counters.iter_mut().zip(self.counters) {
            *c = c.wrapping_add(i64::from_be_bytes(*b));
        }
    }
}

#[cfg(test)]
mod tests;
