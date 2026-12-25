// SPDX-License-Identifier: Apache-2.0
//! `sin` and `cos` as `HotSpot` computes `java.lang.Math`'s on aarch64.
//!
//! The JVM's aarch64 intrinsics are fdlibm's algorithm with fused
//! multiply-adds, a slightly different split of `cos`'s kernel and no short
//! cut in the reduction for small multiples of pi/2. Which
//! operations are fused was fitted against the JVM's answers (JDK 21, the
//! `apache/spark:4.2.0` image), not taken from `HotSpot`'s source. Every
//! multiply-add that changes a result is spelled `mul_add`, so these functions
//! give the same bits on any CPU. `tan` needs none of this: `libm`'s matches.
//!
//! The kernels and the argument reduction follow fdlibm (Copyright (C) 1993
//! by Sun Microsystems, Inc.: "Permission to use, copy, modify, and distribute
//! this software is freely granted, provided that this notice is preserved")
//! as ported by rust-lang/libm (MIT, see the repository `NOTICE`).

mod reduce;

use reduce::rem_pio2;

/// fdlibm's `__kernel_sin` coefficients.
const S: [f64; 6] = [
    -1.666_666_666_666_663_2e-1,
    8.333_333_333_322_49e-3,
    -1.984_126_982_985_795e-4,
    2.755_731_370_707_006_8e-6,
    -2.505_076_025_340_686_3e-8,
    1.589_690_995_211_55e-10,
];

/// fdlibm's `__kernel_cos` coefficients.
const C: [f64; 6] = [
    4.166_666_666_666_66e-2,
    -1.388_888_888_887_411e-3,
    2.480_158_728_947_673e-5,
    -2.755_731_435_139_066_3e-7,
    2.087_572_321_298_175e-9,
    -1.135_964_755_778_819_5e-11,
];

/// The largest high word of `|x|` that needs no reduction (pi/4).
const PIO4_HIGH: u32 = 0x3fe9_21fb;

/// The part of the `sin` series above the cubic term, divided by `x^5`.
fn sin_tail(z: f64) -> f64 {
    let [_, s2, s3, s4, s5, s6] = S;
    let r = (z * s6 + s5) * z + s4;
    z.mul_add(r * z + s3, s2)
}

/// `sin(x)` for `|x| <= pi/4`.
fn sin_direct(x: f64) -> f64 {
    let [s1, ..] = S;
    let z = x * x;
    let v = z * x;
    v.mul_add(z.mul_add(sin_tail(z), s1), x)
}

/// `sin(x + y)` for a reduced argument, `y` the tail of `x`.
fn sin_reduced(x: f64, y: f64) -> f64 {
    let [s1, ..] = S;
    let z = x * x;
    let v = z * x;
    let a = (-v).mul_add(sin_tail(z), 0.5 * y);
    let b = z.mul_add(a, -y);
    x - (-v).mul_add(s1, b)
}

/// `cos`'s series above the quadratic term, less the first-order effect of `y`.
fn cos_tail(x: f64, y: f64) -> f64 {
    let [c1, c2, c3, c4, c5, c6] = C;
    let z = x * x;
    let p = z.mul_add(
        z.mul_add(z.mul_add(z.mul_add(z.mul_add(c6, c5), c4), c3), c2),
        c1,
    );
    (z * z).mul_add(p, -(x * y))
}

/// `1 - x^2/2 + t`, rounding through the split `1 - qx` of fdlibm.
fn cos_sum(x: f64, t: f64, qx: f64) -> f64 {
    let z = x * x;
    (1.0 - qx) - ((0.5 * z - qx) - t)
}

/// `cos(x)` for `|x| <= pi/4`.
fn cos_direct(x: f64) -> f64 {
    let ix = high_word(x);
    let t = cos_tail(x, 0.0);
    if ix < 0x3fd3_3333 {
        // |x| < 0.3
        return 1.0 - (0.5 * (x * x) - t);
    }
    let qx = if ix > 0x3fe9_0000 {
        0.281_25
    } else {
        // x/4, truncated to its high word.
        f64::from_bits(u64::from(ix.wrapping_sub(0x0020_0000)) << 32)
    };
    cos_sum(x, t, qx)
}

/// `cos(x + y)` for a reduced argument. `qx` is the constant the JVM uses for
/// every reduced argument, whatever its size.
fn cos_reduced(x: f64, y: f64) -> f64 {
    cos_sum(x, cos_tail(x, y), 0.281_25)
}

/// The high 32 bits of `|x|`.
fn high_word(x: f64) -> u32 {
    let [a, b, c, d, ..] = x.abs().to_bits().to_be_bytes();
    u32::from_be_bytes([a, b, c, d])
}

/// The JVM's `Math.sin` on aarch64.
pub(super) fn sin(x: f64) -> f64 {
    let ix = high_word(x);
    if ix <= PIO4_HIGH {
        // Below 2^-26 the result is `x`, keeping the sign of zero.
        return if ix < 0x3e50_0000 { x } else { sin_direct(x) };
    }
    if !x.is_finite() {
        return f64::NAN;
    }
    let (n, y0, y1) = rem_pio2(x);
    match n & 3 {
        0 => sin_reduced(y0, y1),
        1 => cos_reduced(y0, y1),
        2 => -sin_reduced(y0, y1),
        _ => -cos_reduced(y0, y1),
    }
}

/// The JVM's `Math.cos` on aarch64.
pub(super) fn cos(x: f64) -> f64 {
    if high_word(x) <= PIO4_HIGH {
        return cos_direct(x);
    }
    if !x.is_finite() {
        return f64::NAN;
    }
    let (n, y0, y1) = rem_pio2(x);
    match n & 3 {
        0 => cos_reduced(y0, y1),
        1 => -sin_reduced(y0, y1),
        2 => -cos_reduced(y0, y1),
        _ => sin_reduced(y0, y1),
    }
}

#[cfg(test)]
mod tests {
    use super::{cos, sin};

    /// Answers of `Math.sin` and `Math.cos` on an aarch64 JVM, one input per
    /// line as `input sin cos`, in hexadecimal bits.
    const GOLDENS: &str = include_str!("../../tests/data/trig_jdk21_aarch64.tsv");

    fn bits(field: Option<&str>) -> Option<u64> {
        u64::from_str_radix(field?, 16).ok()
    }

    #[test]
    fn matches_the_aarch64_jvm() {
        let mut rows = 0_usize;
        for line in GOLDENS.lines().filter(|l| !l.starts_with('#')) {
            let mut fields = line.split('\t');
            let row = (
                bits(fields.next()),
                bits(fields.next()),
                bits(fields.next()),
            );
            assert!(
                matches!(row, (Some(_), Some(_), Some(_))),
                "bad row {line:?}"
            );
            let (Some(x), Some(s), Some(c)) = row else {
                continue;
            };
            let x = f64::from_bits(x);
            for (name, got, want) in [("sin", sin(x), s), ("cos", cos(x), c)] {
                let want = f64::from_bits(want);
                assert!(
                    got.to_bits() == want.to_bits() || (got.is_nan() && want.is_nan()),
                    "{name}({x:e}) = {got:e}, the JVM says {want:e}"
                );
            }
            rows = rows.saturating_add(1);
        }
        assert!(rows > 1000, "only {rows} goldens");
    }
}
