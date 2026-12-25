// SPDX-License-Identifier: Apache-2.0
//! Item encodings of the `approx_top_k` sketch bytes (IE-2b): ports of the datasketches-java 6.2.0
//! `ArrayOf*SerDe` classes Spark 4.2 picks per item type (`ApproxTopK.genSketchSerDe`), Spark's own
//! `ArrayOfDecimalsSerDe`, and the Spark `Decimal` key with the Scala 2.13 `BigDecimal.hashCode` the
//! Java map places it by.

use super::approx_top_k::{JavaDouble, JavaFloat, JavaItem};

/// Type tags of `ArrayOfNumbersSerDe` (one byte before each value).
const INTEGER_TAG: u8 = 9;
const SHORT_TAG: u8 = 3;
const BYTE_TAG: u8 = 2;
const FLOAT_TAG: u8 = 6;

/// How one item type is written after the counts of a serialized sketch.
pub trait ItemSerDe: JavaItem + Sized {
    /// What reading needs beyond the bytes (a decimal's precision and scale).
    type Context: Copy;

    /// Appends `items`, in order, to `out`.
    fn write_items(items: &[&Self], out: &mut Vec<u8>);

    /// Reads `n` items from the front of `bytes`; `None` when the bytes run out or are malformed.
    fn read_items(bytes: &[u8], n: usize, ctx: Self::Context) -> Option<Vec<Self>>;
}

/// A cursor over the item bytes; every read is bounds-checked.
struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let end = self.pos.checked_add(N)?;
        let out = self.bytes.get(self.pos..end)?.try_into().ok()?;
        self.pos = end;
        Some(out)
    }

    fn slice(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(len)?;
        let out = self.bytes.get(self.pos..end)?;
        self.pos = end;
        Some(out)
    }

    fn byte(&mut self) -> Option<u8> {
        self.take::<1>().map(|[b]| b)
    }

    fn len_prefix(&mut self) -> Option<usize> {
        usize::try_from(i32::from_le_bytes(self.take::<4>()?)).ok()
    }
}

/// `ArrayOfBooleansSerDe`: one bit per item, bit `i & 7` of byte `i >> 3`.
impl ItemSerDe for bool {
    type Context = ();

    fn write_items(items: &[&Self], out: &mut Vec<u8>) {
        for chunk in items.chunks(8) {
            let byte = chunk
                .iter()
                .enumerate()
                .fold(0_u8, |acc, (i, v)| if **v { acc | (1 << i) } else { acc });
            out.push(byte);
        }
    }

    fn read_items(bytes: &[u8], n: usize, (): ()) -> Option<Vec<Self>> {
        let needed = n.div_ceil(8);
        let packed = bytes.get(..needed)?;
        Some(
            (0..n)
                .map(|i| packed[i >> 3] & (1 << (i & 7)) != 0)
                .collect(),
        )
    }
}

/// Reads `n` `ArrayOfNumbersSerDe` values that must all carry `tag`.
fn read_numbers<T, const N: usize>(
    bytes: &[u8],
    n: usize,
    tag: u8,
    decode: impl Fn([u8; N]) -> T,
) -> Option<Vec<T>> {
    let mut r = Reader::new(bytes);
    (0..n)
        .map(|_| {
            if r.byte()? != tag {
                return None;
            }
            r.take::<N>().map(&decode)
        })
        .collect()
}

/// `ArrayOfNumbersSerDe` over boxed `Byte`.
impl ItemSerDe for i8 {
    type Context = ();

    fn write_items(items: &[&Self], out: &mut Vec<u8>) {
        for v in items {
            out.push(BYTE_TAG);
            out.extend_from_slice(&v.to_le_bytes());
        }
    }

    fn read_items(bytes: &[u8], n: usize, (): ()) -> Option<Vec<Self>> {
        read_numbers(bytes, n, BYTE_TAG, i8::from_le_bytes)
    }
}

/// `ArrayOfNumbersSerDe` over boxed `Short`.
impl ItemSerDe for i16 {
    type Context = ();

    fn write_items(items: &[&Self], out: &mut Vec<u8>) {
        for v in items {
            out.push(SHORT_TAG);
            out.extend_from_slice(&v.to_le_bytes());
        }
    }

    fn read_items(bytes: &[u8], n: usize, (): ()) -> Option<Vec<Self>> {
        read_numbers(bytes, n, SHORT_TAG, i16::from_le_bytes)
    }
}

/// `ArrayOfNumbersSerDe` over boxed `Integer` (Spark's `INT` and `DATE`).
impl ItemSerDe for i32 {
    type Context = ();

    fn write_items(items: &[&Self], out: &mut Vec<u8>) {
        for v in items {
            out.push(INTEGER_TAG);
            out.extend_from_slice(&v.to_le_bytes());
        }
    }

    fn read_items(bytes: &[u8], n: usize, (): ()) -> Option<Vec<Self>> {
        read_numbers(bytes, n, INTEGER_TAG, i32::from_le_bytes)
    }
}

/// `ArrayOfNumbersSerDe` over boxed `Float`.
impl ItemSerDe for JavaFloat {
    type Context = ();

    fn write_items(items: &[&Self], out: &mut Vec<u8>) {
        for v in items {
            out.push(FLOAT_TAG);
            out.extend_from_slice(&v.0.to_le_bytes());
        }
    }

    fn read_items(bytes: &[u8], n: usize, (): ()) -> Option<Vec<Self>> {
        read_numbers(bytes, n, FLOAT_TAG, |b| JavaFloat(f32::from_le_bytes(b)))
    }
}

/// `ArrayOfLongsSerDe` (Spark's `BIGINT`, `TIMESTAMP` and `TIMESTAMP_NTZ`).
impl ItemSerDe for i64 {
    type Context = ();

    fn write_items(items: &[&Self], out: &mut Vec<u8>) {
        for v in items {
            out.extend_from_slice(&v.to_le_bytes());
        }
    }

    fn read_items(bytes: &[u8], n: usize, (): ()) -> Option<Vec<Self>> {
        let mut r = Reader::new(bytes);
        (0..n)
            .map(|_| r.take::<8>().map(i64::from_le_bytes))
            .collect()
    }
}

/// `ArrayOfDoublesSerDe`.
impl ItemSerDe for JavaDouble {
    type Context = ();

    fn write_items(items: &[&Self], out: &mut Vec<u8>) {
        for v in items {
            out.extend_from_slice(&v.0.to_le_bytes());
        }
    }

    fn read_items(bytes: &[u8], n: usize, (): ()) -> Option<Vec<Self>> {
        let mut r = Reader::new(bytes);
        (0..n)
            .map(|_| r.take::<8>().map(|b| JavaDouble(f64::from_le_bytes(b))))
            .collect()
    }
}

/// `ArrayOfStringsSerDe`: a little-endian `i32` byte length, then UTF-8. Malformed UTF-8 decodes
/// with replacement characters, as Java's `new String(bytes, UTF_8)` does.
impl ItemSerDe for String {
    type Context = ();

    fn write_items(items: &[&Self], out: &mut Vec<u8>) {
        for v in items {
            let len = i32::try_from(v.len()).unwrap_or(i32::MAX);
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(v.as_bytes());
        }
    }

    fn read_items(bytes: &[u8], n: usize, (): ()) -> Option<Vec<Self>> {
        let mut r = Reader::new(bytes);
        (0..n)
            .map(|_| {
                let len = r.len_prefix()?;
                Some(String::from_utf8_lossy(r.slice(len)?).into_owned())
            })
            .collect()
    }
}

/// A Spark `Decimal` item of a `DECIMAL(precision, scale)` column: equal when the values are
/// (one column has one scale), placed by Scala's `BigDecimal.hashCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SparkDecimal {
    /// The unscaled value.
    pub unscaled: i128,
    /// The column's precision (1 to 38).
    pub precision: u8,
    /// The column's scale.
    pub scale: u8,
}

/// Largest precision a `DECIMAL` keeps in an `Int` / a `Long` (`Decimal.MAX_INT_DIGITS` and
/// `MAX_LONG_DIGITS`).
const MAX_INT_DIGITS: u8 = 9;
const MAX_LONG_DIGITS: u8 = 18;

impl JavaItem for SparkDecimal {
    fn java_hash_code(&self) -> i32 {
        scala_big_decimal_hash(self.unscaled, i32::from(self.scale))
    }
}

/// Spark's `ArrayOfDecimalsSerDe`: an `Integer` of `ArrayOfNumbersSerDe` up to precision 9, a long of
/// `ArrayOfLongsSerDe` up to 18, else a little-endian `i32` length and the unscaled value's
/// `BigInteger.toByteArray` (big-endian two's complement, fewest bytes).
impl ItemSerDe for SparkDecimal {
    type Context = (u8, u8);

    fn write_items(items: &[&Self], out: &mut Vec<u8>) {
        for v in items {
            if v.precision <= MAX_INT_DIGITS {
                out.push(INTEGER_TAG);
                #[expect(clippy::cast_possible_truncation, reason = "Java's (int) narrowing")]
                out.extend_from_slice(&(v.unscaled as i32).to_le_bytes());
            } else if v.precision <= MAX_LONG_DIGITS {
                #[expect(clippy::cast_possible_truncation, reason = "Java's (long) narrowing")]
                out.extend_from_slice(&(v.unscaled as i64).to_le_bytes());
            } else {
                let be = big_integer_bytes(v.unscaled);
                let len = i32::try_from(be.len()).unwrap_or(i32::MAX);
                out.extend_from_slice(&len.to_le_bytes());
                out.extend_from_slice(&be);
            }
        }
    }

    fn read_items(bytes: &[u8], n: usize, (precision, scale): (u8, u8)) -> Option<Vec<Self>> {
        let make = |unscaled| SparkDecimal {
            unscaled,
            precision,
            scale,
        };
        if precision <= MAX_INT_DIGITS {
            return read_numbers(bytes, n, INTEGER_TAG, |b| {
                make(i128::from(i32::from_le_bytes(b)))
            });
        }
        let mut r = Reader::new(bytes);
        if precision <= MAX_LONG_DIGITS {
            return (0..n)
                .map(|_| {
                    r.take::<8>()
                        .map(|b| make(i128::from(i64::from_le_bytes(b))))
                })
                .collect();
        }
        (0..n)
            .map(|_| {
                let len = r.len_prefix()?;
                from_big_integer_bytes(r.slice(len)?).map(make)
            })
            .collect()
    }
}

/// `BigInteger.toByteArray`: big-endian two's complement in the fewest bytes that keep the sign.
fn big_integer_bytes(v: i128) -> Vec<u8> {
    let bytes = v.to_be_bytes();
    let mut start = 0;
    while start + 1 < bytes.len() {
        let (b, next) = (bytes[start], bytes[start + 1]);
        let redundant = (b == 0x00 && next & 0x80 == 0) || (b == 0xff && next & 0x80 != 0);
        if !redundant {
            break;
        }
        start += 1;
    }
    bytes[start..].to_vec()
}

/// The inverse of [`big_integer_bytes`]; `None` for an empty array or one past 128 bits.
fn from_big_integer_bytes(be: &[u8]) -> Option<i128> {
    let first = *be.first()?;
    if be.len() > 16 {
        return None;
    }
    let fill = if first & 0x80 != 0 { 0xff } else { 0x00 };
    let mut buf = [fill; 16];
    buf[16 - be.len()..].copy_from_slice(be);
    Some(i128::from_be_bytes(buf))
}

/// `java.math.BigInteger.hashCode`: the magnitude's 32-bit words, most significant first, folded with
/// `31 * h + word`, times the sign.
fn big_integer_hash(v: i128) -> i32 {
    let mag = v.unsigned_abs();
    let words = (0..4)
        .rev()
        .map(|i| u32::try_from((mag >> (32 * i)) & u128::from(u32::MAX)).unwrap_or(0))
        .skip_while(|w| *w == 0);
    let h = words.fold(0_i32, |h, w| {
        h.wrapping_mul(31).wrapping_add(w.cast_signed())
    });
    match v.signum() {
        -1 => h.wrapping_neg(),
        1 => h,
        _ => 0,
    }
}

/// `scala.runtime.Statics.longHash`: the `Int` when the value fits one, else `Long.hashCode`.
fn long_hash(v: i64) -> i32 {
    match i32::try_from(v) {
        Ok(i) => i,
        Err(_) => {
            #[expect(clippy::cast_possible_truncation, reason = "Java's (int) narrowing")]
            let h = (v ^ (v.cast_unsigned() >> 32).cast_signed()) as i32;
            h
        }
    }
}

/// `scala.util.hashing.MurmurHash3.mixLast`.
fn mix_last(hash: i32, data: i32) -> i32 {
    let k = data
        .wrapping_mul(0xcc9e_2d51_u32.cast_signed())
        .rotate_left(15)
        .wrapping_mul(0x1b87_3593);
    hash ^ k
}

/// `unscaled * 10^-scale` with trailing zeros of the unscaled value moved into the scale
/// (`BigDecimal.stripTrailingZeros`; zero keeps scale 0).
fn strip_trailing_zeros(mut unscaled: i128, mut scale: i32) -> (i128, i32) {
    if unscaled == 0 {
        return (0, 0);
    }
    while unscaled % 10 == 0 {
        unscaled /= 10;
        scale -= 1;
    }
    (unscaled, scale)
}

/// Scala 2.13 `BigDecimal.hashCode` of `unscaled * 10^-scale`, which Spark's `Decimal.hashCode`
/// returns: a whole value hashes as its `BigInt`; a value a `Double` holds exactly (in the sense of
/// `isDecimalDouble`: the shortest decimal of the nearest double is the value) as that double's `##`;
/// anything else mixes the stripped unscaled `BigInteger.hashCode` with the stripped scale.
fn scala_big_decimal_hash(unscaled: i128, scale: i32) -> i32 {
    let (stripped, stripped_scale) = strip_trailing_zeros(unscaled, scale);
    if stripped_scale <= 0 {
        // `isWhole`: hash the integer value as a `BigInt`. A whole DECIMAL(38) value fits i128.
        let mut whole = stripped;
        for _ in 0..(-stripped_scale) {
            whole = whole.saturating_mul(10);
        }
        return match i64::try_from(whole) {
            Ok(l) => long_hash(l),
            Err(_) => big_integer_hash(whole),
        };
    }
    if let Some(d) = decimal_double(stripped, stripped_scale) {
        // Not whole, so `doubleHash` skips its int and long cases.
        #[expect(clippy::cast_possible_truncation, reason = "Java's (float) narrowing")]
        let f = d as f32;
        return if f64::from(f) == d {
            JavaFloat(f).java_hash_code()
        } else {
            JavaDouble(d).java_hash_code()
        };
    }
    mix_last(big_integer_hash(stripped), stripped_scale)
}

/// `isDecimalDouble` for a stripped, non-whole value: the nearest double when its shortest decimal
/// form (`Double.toString`) has the same value, else `None`.
fn decimal_double(stripped: i128, scale: i32) -> Option<f64> {
    let d: f64 = format!("{stripped}e-{scale}").parse().ok()?;
    if !d.is_finite() {
        return None;
    }
    // Rust's `{:e}` is the shortest round-trip form, as `Double.toString` is from JDK 19 on.
    let text = format!("{d:e}");
    let (mantissa, exp) = text.split_once('e')?;
    let exp: i32 = exp.parse().ok()?;
    let (int_part, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits: i128 = format!("{int_part}{frac}").parse().ok()?;
    let frac_len = i32::try_from(frac.len()).ok()?;
    let (m, s) = strip_trailing_zeros(digits, frac_len - exp);
    (m == stripped && s == scale).then_some(d)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(unscaled: i128, precision: u8, scale: u8) -> SparkDecimal {
        SparkDecimal {
            unscaled,
            precision,
            scale,
        }
    }

    #[test]
    fn big_integer_bytes_match_java() {
        assert_eq!(big_integer_bytes(1_000_000), vec![0x0f, 0x42, 0x40]);
        assert_eq!(big_integer_bytes(0), vec![0x00]);
        assert_eq!(big_integer_bytes(-1), vec![0xff]);
        assert_eq!(big_integer_bytes(128), vec![0x00, 0x80]);
        assert_eq!(big_integer_bytes(-129), vec![0xff, 0x7f]);
        for v in [0, 1, -1, 128, -129, i128::MAX, i128::MIN, 10_i128.pow(37)] {
            assert_eq!(from_big_integer_bytes(&big_integer_bytes(v)), Some(v));
        }
        assert_eq!(from_big_integer_bytes(&[]), None);
        assert_eq!(from_big_integer_bytes(&[0; 17]), None);
    }

    #[test]
    fn big_decimal_hash_matches_scala() {
        // Whole values hash as their integer.
        assert_eq!(dec(-300, 10, 2).java_hash_code(), -3);
        assert_eq!(dec(1_000_000, 38, 6).java_hash_code(), 1);
        assert_eq!(dec(0, 10, 2).java_hash_code(), 0);
        assert_eq!(scala_big_decimal_hash(1 << 40, 0), long_hash(1 << 40));
        assert_eq!(
            scala_big_decimal_hash(1 << 80, 0),
            big_integer_hash(1 << 80)
        );
        // 1.10 is the double 1.1, which a float does not hold.
        assert_eq!(
            dec(110, 10, 2).java_hash_code(),
            JavaDouble(1.1).java_hash_code()
        );
        // 0.5 is a float as well.
        assert_eq!(
            dec(5, 3, 1).java_hash_code(),
            JavaFloat(0.5).java_hash_code()
        );
        // 38 digits are not a double: the stripped unscaled hash, mixed with the scale.
        let big = 12_345_678_901_234_567_890_123_456_789_012_345_678_i128;
        assert_eq!(
            dec(big, 38, 6).java_hash_code(),
            mix_last(big_integer_hash(big), 6)
        );
        assert_eq!(decimal_double(3, 17), Some(3e-17));
        assert_eq!(decimal_double(30_000_000_000_000_001, 17), None);
    }

    #[test]
    fn big_integer_hash_matches_java() {
        // new BigInteger("4294967296").hashCode() == 31; negative values negate.
        assert_eq!(big_integer_hash(1 << 32), 31);
        assert_eq!(big_integer_hash(-(1 << 32)), -31);
        assert_eq!(big_integer_hash(0), 0);
        assert_eq!(big_integer_hash(7), 7);
    }

    #[test]
    fn items_round_trip() {
        fn round<T: ItemSerDe + std::fmt::Debug>(items: &[T], ctx: T::Context) {
            let refs: Vec<&T> = items.iter().collect();
            let mut out = Vec::new();
            T::write_items(&refs, &mut out);
            assert_eq!(
                T::read_items(&out, items.len(), ctx).as_deref(),
                Some(items)
            );
            if !out.is_empty() {
                assert_eq!(T::read_items(&out[..out.len() - 1], items.len(), ctx), None);
            }
        }
        round(
            &[true, false, true, true, false, false, false, true, true],
            (),
        );
        round(&[1_i8, -2], ());
        round(&[1_i16, -2], ());
        round(&[1_i32, -2], ());
        round(&[1_i64, -2], ());
        round(&[JavaFloat(1.5)], ());
        round(&[JavaDouble(-2.5)], ());
        round(&["a".to_owned(), "\u{e9}t\u{e9}".to_owned()], ());
        round(&[dec(110, 9, 2), dec(-3, 9, 2)], (9, 2));
        round(&[dec(110, 18, 2)], (18, 2));
        round(&[dec(-(10_i128.pow(30)), 38, 6)], (38, 6));
        // A wrong type tag is refused.
        assert_eq!(i16::read_items(&[INTEGER_TAG, 1, 0, 0, 0], 1, ()), None);
    }
}
