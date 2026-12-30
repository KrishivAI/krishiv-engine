// SPDX-License-Identifier: Apache-2.0
//! fdlibm's reduction of an angle by multiples of pi/2 (`__ieee754_rem_pio2`
//! and `__kernel_rem_pio2`), ported from rust-lang/libm 0.2.16 (MIT, see the
//! repository `NOTICE`). Copyright (C) 1993 by Sun Microsystems, Inc.:
//! "Permission to use, copy, modify, and distribute this software is freely
//! granted, provided that this notice is preserved."

/// 2/pi.
const INV_PIO2: f64 = std::f64::consts::FRAC_2_PI;
/// The first 33 bits of pi/2, and the rest.
const PIO2_1: f64 = 1.570_796_326_734_125_6;
const PIO2_1T: f64 = 6.077_100_506_506_192e-11;
/// The second 33 bits of pi/2, and the rest.
const PIO2_2: f64 = 6.077_100_506_303_966e-11;
const PIO2_2T: f64 = 2.022_266_248_795_950_6e-21;
/// The third 33 bits of pi/2, and the rest.
const PIO2_3: f64 = 2.022_266_248_711_166_5e-21;
const PIO2_3T: f64 = 8.478_427_660_368_9e-32;
/// 1.5 * 2^52: adding and subtracting it rounds to an integer.
const TO_INT: f64 = 6_755_399_441_055_744.0;
/// 2^24.
const TWO24: f64 = 16_777_216.0;
/// 2^-24.
const TWON24: f64 = 1.0 / TWO24;

/// The bits of 2/pi, 24 at a time: enough for every finite `f64`.
const IPIO2: [i32; 66] = [
    0xA2_F983, 0x6E_4E44, 0x15_29FC, 0x27_57D1, 0xF5_34DD, 0xC0_DB62, 0x95_993C, 0x43_9041,
    0xFE_5163, 0xAB_DEBB, 0xC5_61B7, 0x24_6E3A, 0x42_4DD2, 0xE0_0649, 0x2E_EA09, 0xD1_921C,
    0xFE_1DEB, 0x1C_B129, 0xA7_3EE8, 0x82_35F5, 0x2E_BB44, 0x84_E99C, 0x70_26B4, 0x5F_7E41,
    0x39_91D6, 0x39_8353, 0x39_F49C, 0x84_5F8B, 0xBD_F928, 0x3B_1FF8, 0x97_FFDE, 0x05_980F,
    0xEF_2F11, 0x8B_5A0A, 0x6D_1F6D, 0x36_7ECF, 0x27_CB09, 0xB7_4F46, 0x3F_669E, 0x5F_EA2D,
    0x75_27BA, 0xC7_EBE5, 0xF1_7B3D, 0x07_39F7, 0x8A_5292, 0xEA_6BFB, 0x5F_B11F, 0x8D_5D08,
    0x56_0330, 0x46_FC7B, 0x6B_ABF0, 0xCF_BC20, 0x9A_F436, 0x1D_A9E3, 0x91_615E, 0xE6_1B08,
    0x65_9985, 0x5F_14A0, 0x68_408D, 0xFF_D880, 0x4D_7327, 0x31_0606, 0x15_56CA, 0x73_A8C9,
    0x60_E27B, 0xC0_8C6B,
];

/// pi/2 split into pieces of 24 bits.
const PIO2: [f64; 8] = [
    1.570_796_251_296_997e0,
    7.549_789_415_861_596e-8,
    5.390_302_529_957_765e-15,
    3.282_003_415_807_913e-22,
    1.270_655_753_080_676e-29,
    1.229_333_089_811_113_3e-36,
    2.733_700_538_164_645_6e-44,
    2.167_416_838_778_048_2e-51,
];

/// `n` and `y0 + y1` with `x = n * pi/2 + y0 + y1`, for finite `x` above pi/4.
pub(super) fn rem_pio2(x: f64) -> (i32, f64, f64) {
    let ix = super::high_word(x);
    if ix < 0x4139_21fb {
        // |x| < 2^20 * pi/2
        return medium(x, ix);
    }
    large(x, ix)
}

/// The biased exponent of `x`.
fn exponent(x: f64) -> u32 {
    (super::high_word(x) >> 20) & 0x7ff
}

/// Reduction by up to three pieces of pi/2.
#[expect(
    clippy::cast_possible_truncation,
    reason = "|x| < 2^20 * pi/2, so n fits an i32"
)]
fn medium(x: f64, ix: u32) -> (i32, f64, f64) {
    let n = x * INV_PIO2 + TO_INT - TO_INT;
    let mut r = x - n * PIO2_1;
    let mut w = n * PIO2_1T;
    let mut y0 = r - w;
    let ex = ix >> 20;
    if ex.saturating_sub(exponent(y0)) > 16 {
        let t = r;
        w = n * PIO2_2;
        r = t - w;
        w = n * PIO2_2T - ((t - r) - w);
        y0 = r - w;
        if ex.saturating_sub(exponent(y0)) > 49 {
            let t = r;
            w = n * PIO2_3;
            r = t - w;
            w = n * PIO2_3T - ((t - r) - w);
            y0 = r - w;
        }
    }
    (n as i32, y0, (r - y0) - w)
}

/// Reduction of a large argument (Payne and Hanek).
fn large(x: f64, ix: u32) -> (i32, f64, f64) {
    // z = |x| scaled into [2^23, 2^24).
    let mut z = f64::from_bits((x.to_bits() & (u64::MAX >> 12)) | ((0x3ff + 23) << 52));
    let mut tx = [0.0; 3];
    for t in tx.iter_mut().take(2) {
        *t = z.trunc();
        z = (z - *t) * TWO24;
    }
    if let Some(last) = tx.last_mut() {
        *last = z;
    }
    let len = tx
        .iter()
        .rposition(|&t| t != 0.0)
        .map_or(1, |i| i.wrapping_add(1));
    // Negative for |x| below 2^23.
    let e0 = i32::try_from(ix >> 20)
        .unwrap_or(0)
        .saturating_sub(0x3ff + 23);
    let (n, y0, y1) = kernel_rem_pio2(tx.get(..len).unwrap_or(&tx), e0);
    if x.is_sign_negative() {
        (n.wrapping_neg(), -y0, -y1)
    } else {
        (n, y0, y1)
    }
}

/// `x * 2^n` for the small exponents the reduction meets. The power of two is
/// built from its bits: `powi` is not exact everywhere (Miri adds an error).
fn scale(x: f64, n: i32) -> f64 {
    x * f64::from_bits(u64::from(0x3ff_u32.saturating_add_signed(n)) << 52)
}

/// `__kernel_rem_pio2` at double precision: `x` holds the argument in pieces of
/// 24 bits, the first scaled by `2^e0`.
#[expect(
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    reason = "fdlibm's indices and 24-bit digits are bounded by the algorithm"
)]
fn kernel_rem_pio2(x: &[f64], e0: i32) -> (i32, f64, f64) {
    const JK: usize = 4;
    let jx = x.len() - 1;
    let jv = ((e0 - 3) / 24).max(0);
    let mut q0 = e0 - 24 * (jv + 1);
    let jv = usize::try_from(jv).unwrap_or(0);
    let digit = |i: usize| f64::from(IPIO2[i]);

    let mut f = [0.0_f64; 20];
    let mut q = [0.0_f64; 20];
    let mut iq = [0_i32; 20];
    for (i, f) in f.iter_mut().enumerate().take(jx + JK + 1) {
        *f = if jv + i < jx { 0.0 } else { digit(jv + i - jx) };
    }
    let dot = |f: &[f64; 20], i: usize| (0..=jx).fold(0.0, |s, j| s + x[j] * f[jx + i - j]);
    for (i, q) in q.iter_mut().enumerate().take(JK + 1) {
        *q = dot(&f, i);
    }

    let mut jz = JK;
    let (mut z, n, ih) = loop {
        // Distil q into the 24-bit digits iq, most significant last.
        let mut z = q[jz];
        for (i, j) in (1..=jz).rev().enumerate() {
            let fw = f64::from((TWON24 * z) as i32);
            iq[i] = (z - TWO24 * fw) as i32;
            z = q[j - 1] + fw;
        }
        z = scale(z, q0);
        z -= 8.0 * (z * 0.125).floor();
        let mut n = z as i32;
        z -= f64::from(n);
        let mut ih = 0;
        if q0 > 0 {
            let i = iq[jz - 1] >> (24 - q0);
            n += i;
            iq[jz - 1] -= i << (24 - q0);
            ih = iq[jz - 1] >> (23 - q0);
        } else if q0 == 0 {
            ih = iq[jz - 1] >> 23;
        } else if z >= 0.5 {
            ih = 2;
        }
        if ih > 0 {
            // q > 0.5: take 1 - q.
            n += 1;
            let mut carry = false;
            for d in iq.iter_mut().take(jz) {
                if carry {
                    *d = 0x00ff_ffff - *d;
                } else if *d != 0 {
                    carry = true;
                    *d = 0x0100_0000 - *d;
                }
            }
            if q0 == 1 {
                iq[jz - 1] &= 0x007f_ffff;
            } else if q0 == 2 {
                iq[jz - 1] &= 0x003f_ffff;
            }
            if ih == 2 {
                z = 1.0 - z;
                if carry {
                    z -= scale(1.0, q0);
                }
            }
        }
        if z == 0.0 && iq[JK..jz].iter().all(|&d| d == 0) {
            // Total cancellation: take more digits of 2/pi.
            let k = 1 + iq[..JK].iter().rev().take_while(|&&d| d == 0).count();
            for i in jz + 1..=jz + k {
                f[jx + i] = digit(jv + i);
                q[i] = dot(&f, i);
            }
            jz += k;
            continue;
        }
        break (z, n, ih);
    };

    if z == 0.0 {
        jz -= 1;
        q0 -= 24;
        while iq[jz] == 0 {
            jz -= 1;
            q0 -= 24;
        }
    } else {
        z = scale(z, -q0);
        if z >= TWO24 {
            let fw = f64::from((TWON24 * z) as i32);
            iq[jz] = (z - TWO24 * fw) as i32;
            jz += 1;
            q0 += 24;
            iq[jz] = fw as i32;
        } else {
            iq[jz] = z as i32;
        }
    }

    // Back to floating point, then multiply by pi/2.
    let mut fw = scale(1.0, q0);
    for i in (0..=jz).rev() {
        q[i] = fw * f64::from(iq[i]);
        fw *= TWON24;
    }
    let mut fq = [0.0_f64; 20];
    for i in (0..=jz).rev() {
        fq[jz - i] = (0..=JK.min(jz - i)).fold(0.0, |s, k| s + PIO2[k] * q[i + k]);
    }
    let y0 = fq[..=jz].iter().rev().fold(0.0, |s, &v| s + v);
    let y1 = fq[1..=jz].iter().fold(fq[0] - y0, |s, &v| s + v);
    if ih == 0 {
        (n & 7, y0, y1)
    } else {
        (n & 7, -y0, -y1)
    }
}
