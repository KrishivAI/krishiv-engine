// SPDX-License-Identifier: Apache-2.0
//! `Decimal.hashCode`, which orders Spark's hash maps of decimals.

use std::io::Write as _;

use crate::cast::text::java_shortest;

/// The `hashCode` of Spark's `Decimal` of `unscaled x 10^-scale`, which is Scala's `BigDecimal.hashCode`
/// and the same for equal values of any scale:
/// - of a whole number, its value where an `Int` holds it, a `Long`'s hash where that does, else
///   `BigInteger.hashCode`;
/// - of a value that is the `Double.toString` of its nearest `double`, the hash of that `double`, or of the
///   `float` equal to it;
/// - else MurmurHash3's last step over the unscaled value's `BigInteger.hashCode` and the scale, both
///   without trailing zeros.
///
/// The second case follows `Double.toString` of JDK 19 and later. Before (Spark 3.5's image runs JDK 11),
/// Java printed a digit too many of a few doubles, whose decimals then hash by the third case.
#[must_use]
pub fn java_decimal_hash(unscaled: i128, scale: u8) -> i32 {
    let (mut unscaled, mut scale) = (unscaled, i32::from(scale));
    if unscaled == 0 {
        return 0;
    }
    while scale > 0 && unscaled % 10 == 0 {
        unscaled /= 10;
        scale = scale.wrapping_sub(1);
    }
    if scale == 0 {
        return whole_hash(unscaled);
    }
    if let Some(v) = as_double(unscaled, scale) {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "Java's narrowing, compared with the double below"
        )]
        let narrow = v as f32;
        #[expect(clippy::float_cmp, reason = "the hash asks for the very same value")]
        if f64::from(narrow) == v {
            return narrow.to_bits().cast_signed();
        }
        return fold(v.to_bits());
    }
    // `MurmurHash3.mixLast(hash, scale)`.
    let k = scale
        .cast_unsigned()
        .wrapping_mul(0xCC9E_2D51)
        .rotate_left(15)
        .wrapping_mul(0x1B87_3593);
    big_integer_hash(unscaled) ^ k.cast_signed()
}

/// Scala's `BigInt.hashCode`.
fn whole_hash(v: i128) -> i32 {
    if let Ok(v) = i32::try_from(v) {
        return v;
    }
    match i64::try_from(v) {
        Ok(v) => fold(v.cast_unsigned()),
        Err(_) => big_integer_hash(v),
    }
}

/// `(int) (bits ^ (bits >>> 32))`, as `Long` and `Double` hash.
fn fold(bits: u64) -> i32 {
    #[expect(clippy::cast_possible_truncation, reason = "the low half is the hash")]
    let low = (bits ^ (bits >> 32)) as u32;
    low.cast_signed()
}

/// `BigInteger.hashCode`: the magnitude's 32-bit words from the first that is not zero (leading zeros add
/// nothing), times the sign.
fn big_integer_hash(v: i128) -> i32 {
    let mut hash = 0_i32;
    for word in v.unsigned_abs().to_be_bytes().as_chunks::<4>().0 {
        hash = hash
            .wrapping_mul(31)
            .wrapping_add(i32::from_be_bytes(*word));
    }
    if v < 0 { hash.wrapping_neg() } else { hash }
}

/// The `double` whose `Double.toString` is `unscaled x 10^-scale` (no trailing zero, `scale > 0`).
fn as_double(unscaled: i128, scale: i32) -> Option<f64> {
    // `Double.toString` has at most 17 digits.
    let digits = u64::try_from(unscaled.unsigned_abs())
        .ok()
        .filter(|&d| d < 100_000_000_000_000_000)?;
    // On the stack: every leading row of a `mode` over decimals comes here. A sign, 17 digits, `e-` and
    // the scale fit with room to spare.
    let mut buf = [0_u8; 32];
    let mut rest = buf.as_mut_slice();
    write!(rest, "{unscaled}e-{scale}").ok()?;
    let unused = rest.len();
    let text = buf.get(..buf.len().saturating_sub(unused))?;
    let v: f64 = std::str::from_utf8(text).ok()?.parse().ok()?;
    let mut s = java_shortest(v)?;
    let mut exp = s.exp.wrapping_sub(i64::from(s.len)).wrapping_add(1);
    while s.digits != 0 && s.digits.is_multiple_of(10) {
        s.digits /= 10;
        exp = exp.wrapping_add(1);
    }
    (s.digits == digits && exp == i64::from(scale).wrapping_neg()).then_some(v)
}

#[cfg(test)]
mod tests {
    use super::java_decimal_hash;

    /// `Decimal(BigDecimal.exact(new java.math.BigDecimal(new BigInteger(u), s)), p, s).hashCode` of
    /// Spark 4.2.0 (JDK 21).
    #[test]
    fn decimals_hash_as_spark_s() {
        let golden: &[(i128, u8, i32)] = &[
            (0, 0, 0),
            (0, 38, 0),
            (1, 0, 1),
            (-1, 0, -1),
            (100, 2, 1),
            (-100, 2, -1),
            (2_147_483_647, 0, 2_147_483_647),
            (2_147_483_648, 0, -2_147_483_648),
            (-2_147_483_648, 0, -2_147_483_648),
            (-2_147_483_649, 0, -2_147_483_648),
            (214_748_364_800, 2, -2_147_483_648),
            (-214_748_364_900, 2, -2_147_483_648),
            (9_223_372_036_854_775_807, 0, -2_147_483_648),
            (9_223_372_036_854_775_808, 0, -2_147_483_648),
            (-9_223_372_036_854_775_808, 0, -2_147_483_648),
            (-9_223_372_036_854_775_809, 0, 2_147_483_647),
            (922_337_203_685_477_580_800, 2, -2_147_483_648),
            (-922_337_203_685_477_580_900, 2, 2_147_483_647),
            (79_228_162_514_264_337_593_543_950_336, 0, 29_791),
            (-79_228_162_514_264_337_593_543_950_336, 0, -29_791),
            (
                99_999_999_999_999_999_999_999_999_999_999_999_999,
                0,
                -983_611_918,
            ),
            (
                -12_345_678_901_234_567_890_123_456_789_012_345_678,
                0,
                -1_911_245_467,
            ),
            (5, 1, 1_056_964_608),
            (-150, 2, -1_077_936_128),
            (25, 2, 1_048_576_000),
            (1, 1, -1_507_852_285),
            (1, 2, 2_016_046_746),
            (-1, 5, 906_465_348),
            (12_345, 2, -1_936_584_703),
            (1, 38, -1_516_158_945),
            (-1, 29, 1_196_419_353),
            (9_007_199_254_740_993, 1, -1_061_971_364),
            (9_007_199_254_740_993, 2, -398_609_221),
            (3_141_592_653_589_793, 18, -1_981_624_921),
            (31_415_926_535_897_932, 18, 312_027_763),
            (314_159_265_358_979_323_846, 29, 568_389_683),
            (5_684_341_886_080_802, 29, 696_254_464),
            (5_684_341_886_080_801, 29, -1_026_555_904),
            (56_843_418_860_808_015, 38, -937_867_487),
            (922_337_203_685_477_580_700, 5, 1_805_136_119),
            (-922_337_203_685_477_580_800, 5, -1_805_136_105),
            (18_446_744_073_709_551_616, 1, -1_017_931_364),
            (
                12_345_678_901_234_567_890_123_456_789_012_345_678,
                18,
                294_148_742,
            ),
            (
                -12_345_678_901_234_567_890_123_456_789_012_345_678,
                38,
                -1_552_597_022,
            ),
            (
                99_999_999_999_999_999_999_999_999_999_999_999_999,
                38,
                -398_536_843,
            ),
            (
                12_345_678_901_234_567_800_000_000_000_000_000_000,
                29,
                2_032_151_590,
            ),
            (35_423_781_916_740_936, 15, 1_008_808_656),
            (62_312_798_500_061_036, 16, 420_714_535),
            (4_761_314_392_089_844, 17, 1_027_802_624),
            (5_659_341_695_718_468, 21, 1_054_325_933),
            (-6250, 4, -1_088_421_888),
            (15_194_084_820_732_556, 17, 155_090_920),
            (8_732_680_053_710_939, 13, -1_601_484_251),
            (7_229_193_013_901_570, 12, 703_059_930),
            (7_725_374_616_476_277, 10, -1_864_767_100),
            (7_249_269_409_179_689, 13, 545_695_595),
            (4_507_614_517_211_914, 14, 1_110_724_089),
            (61_262_060_546_876, 11, 1_082_336_431),
            (7_196_434_020_996_095, 15, 1_075_628_327),
            (3125, 3, 1_078_460_416),
            (1_858_408_984_375, 8, 1_183_920_174),
            (70_550_815_424_712_316, 19, 1_790_325_183),
            (35_069_423_828_125, 10, 1_163_603_732),
            (1_242_669_823_113_829, 19, 956_452_266),
            (12_220_627_069_473_268, 17, 1_069_500_648),
            (3_642_500_638_961_793, 16, -1_076_408_355),
        ];
        for &(u, s, want) in golden {
            assert_eq!(java_decimal_hash(u, s), want, "{u} scale {s}");
        }
    }

    #[test]
    fn equal_values_of_any_scale_hash_alike() {
        for (u, s) in [(15, 1), (-7, 0), (1, 3), (9_007_199_254_740_993, 2)] {
            let want = java_decimal_hash(u, s);
            for zeros in 1..=18_u8 {
                let wider = u * 10_i128.pow(u32::from(zeros));
                assert_eq!(java_decimal_hash(wider, s + zeros), want, "{u} scale {s}");
            }
        }
    }
}
