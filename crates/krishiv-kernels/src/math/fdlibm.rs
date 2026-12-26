// SPDX-License-Identifier: Apache-2.0
//! The fdlibm routines Java's `StrictMath` runs, for the functions where the
//! pure-Rust `libm` crate (musl's algorithms) differs from them in the last
//! bit: `exp`, `expm1`, `log1p`, `pow`, `cosh`, `sinh`, `cbrt`, `log`, `log10`,
//! `hypot`, `acosh`, `tanh` and `atan2`. Spark calls these through the JVM, so reproducing the same algorithm reproduces its bits.
//!
//! The algorithms are Sun Microsystems' fdlibm (1993): "Developed at
//! SunSoft, a Sun Microsystems, Inc. business. Permission to use, copy,
//! modify, and distribute this software is freely granted, provided that this
//! notice is preserved." The bit manipulation is explicit (`wrapping_*`)
//! because the crate denies implicit integer arithmetic.

/// The high 32 bits of `x` (as fdlibm's `__HI`).
fn hi(x: f64) -> i32 {
    let b = x.to_bits().to_be_bytes();
    i32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

/// The low 32 bits of `x` (`__LO`).
fn lo(x: f64) -> u32 {
    let b = x.to_bits().to_be_bytes();
    u32::from_be_bytes([b[4], b[5], b[6], b[7]])
}

/// `x` with its high word replaced (`SET_HIGH_WORD`).
fn with_hi(x: f64, high: i32) -> f64 {
    let h = high.to_be_bytes();
    let l = x.to_bits().to_be_bytes();
    f64::from_bits(u64::from_be_bytes([
        h[0], h[1], h[2], h[3], l[4], l[5], l[6], l[7],
    ]))
}

/// `x` with its low word cleared (`__LO(x) = 0`).
fn chop(x: f64) -> f64 {
    f64::from_bits(x.to_bits() & 0xffff_ffff_0000_0000)
}

const LN2_HI: f64 = 0.693_147_180_369_123_8;
const LN2_LO: f64 = 1.908_214_929_270_587_7e-10;
const INVLN2: f64 = std::f64::consts::LOG2_E;
const O_THRESHOLD: f64 = 709.782_712_893_384;
/// The polynomial of `e_exp.c`, also the tail of `e_pow.c`.
const P1: f64 = 0.166_666_666_666_666_02;
const P2: f64 = -0.002_777_777_777_701_559_3;
const P3: f64 = 6.613_756_321_437_934e-5;
const P4: f64 = -1.653_390_220_546_525_2e-6;
const P5: f64 = 4.138_136_797_057_238_5e-8;

/// The polynomial of `e_log.c`, which `s_log1p.c` repeats.
const LG1: f64 = 6.666_666_666_666_735e-1;
const LG2: f64 = 3.999_999_999_940_942e-1;
const LG3: f64 = 2.857_142_874_366_239e-1;
const LG4: f64 = 2.222_219_843_214_978_4e-1;
const LG5: f64 = 1.818_357_216_161_805e-1;
const LG6: f64 = 1.531_383_769_920_937_3e-1;
const LG7: f64 = 1.479_819_860_511_658_6e-1;

/// `exp(x)` (`e_exp.c`): `2^k * exp(r)` with `|r| <= 0.5 ln2`.
pub(super) fn exp(x: f64) -> f64 {
    const U_THRESHOLD: f64 = -745.133_219_101_941_1;
    const TWOM1000: f64 = f64::from_bits(0x0170_0000_0000_0000);
    let mut high = hi(x);
    let negative = high < 0;
    high &= 0x7fff_ffff;
    if high >= 0x4086_2E42 {
        if high >= 0x7ff0_0000 {
            if ((high & 0xf_ffff).cast_unsigned() | lo(x)) != 0 {
                return x + x;
            }
            return if negative { 0.0 } else { x };
        }
        if x > O_THRESHOLD {
            return f64::INFINITY;
        }
        if x < U_THRESHOLD {
            return 0.0;
        }
    }
    let (mut top, mut low, mut k) = (0.0, 0.0, 0_i32);
    let mut r = x;
    if high > 0x3fd6_2e42 {
        if high < 0x3FF0_A2B2 {
            (top, low, k) = if negative {
                (x + LN2_HI, -LN2_LO, -1)
            } else {
                (x - LN2_HI, LN2_LO, 1)
            };
        } else {
            k = to_int(INVLN2 * x + if negative { -0.5 } else { 0.5 });
            let t = f64::from(k);
            top = x - t * LN2_HI;
            low = t * LN2_LO;
        }
        r = top - low;
    } else if high < 0x3e30_0000 {
        return 1.0 + x;
    }
    let t = r * r;
    let c = r - t * (P1 + t * (P2 + t * (P3 + t * (P4 + t * P5))));
    if k == 0 {
        return 1.0 - ((r * c) / (c - 2.0) - r);
    }
    let y = 1.0 - ((low - (r * c) / (2.0 - c)) - top);
    if k >= -1021 {
        add_exponent(y, k)
    } else {
        add_exponent(y, k.wrapping_add(1000)) * TWOM1000
    }
}

/// C's `(int)x` for a finite `x` within `i32` (truncation toward zero).
#[expect(
    clippy::cast_possible_truncation,
    reason = "callers bound |x| well inside i32; C truncates the same way"
)]
fn to_int(x: f64) -> i32 {
    x as i32
}

/// `__HI(x) += k << 20`: scales a normal `x` by `2^k`.
fn add_exponent(x: f64, k: i32) -> f64 {
    with_hi(x, hi(x).wrapping_add(k.wrapping_shl(20)))
}

/// `expm1(x)` (`s_expm1.c`): `exp(x) - 1` without the cancellation near 0.
pub(super) fn expm1(x: f64) -> f64 {
    const Q1: f64 = -0.033_333_333_333_333_13;
    const Q2: f64 = 0.001_587_301_587_254_814_6;
    const Q3: f64 = -7.936_507_578_674_88e-5;
    const Q4: f64 = 4.008_217_827_329_362e-6;
    const Q5: f64 = -2.010_992_181_836_243_7e-7;
    let mut high = hi(x);
    let negative = high < 0;
    high &= 0x7fff_ffff;
    if high >= 0x4043_687A {
        // |x| >= 56 ln2.
        if high >= 0x4086_2E42 {
            if high >= 0x7ff0_0000 {
                if ((high & 0xf_ffff).cast_unsigned() | lo(x)) != 0 {
                    return x + x;
                }
                return if negative { -1.0 } else { x };
            }
            if x > O_THRESHOLD {
                return f64::INFINITY;
            }
        }
        if negative {
            return -1.0;
        }
    }
    let (mut c, mut k) = (0.0, 0_i32);
    let mut r = x;
    if high > 0x3fd6_2e42 {
        let top;
        let low;
        if high < 0x3FF0_A2B2 {
            (top, low, k) = if negative {
                (x + LN2_HI, -LN2_LO, -1)
            } else {
                (x - LN2_HI, LN2_LO, 1)
            };
        } else {
            k = to_int(INVLN2 * x + if negative { -0.5 } else { 0.5 });
            let t = f64::from(k);
            top = x - t * LN2_HI;
            low = t * LN2_LO;
        }
        r = top - low;
        c = (top - r) - low;
    } else if high < 0x3c90_0000 {
        return x;
    }
    let hfx = 0.5 * r;
    let hxs = r * hfx;
    let r1 = 1.0 + hxs * (Q1 + hxs * (Q2 + hxs * (Q3 + hxs * (Q4 + hxs * Q5))));
    let t = 3.0 - r1 * hfx;
    let mut e = hxs * ((r1 - t) / (6.0 - r * t));
    if k == 0 {
        return r - (r * e - hxs);
    }
    e = r * (e - c) - c;
    e -= hxs;
    if k == -1 {
        return 0.5 * (r - e) - 0.5;
    }
    if k == 1 {
        return if r < -0.25 {
            -2.0 * (e - (r + 0.5))
        } else {
            1.0 + 2.0 * (r - e)
        };
    }
    if k <= -2 || k > 56 {
        return add_exponent(1.0 - (e - r), k) - 1.0;
    }
    let y = if k < 20 {
        // t = 1 - 2^-k
        let t = with_hi(
            1.0,
            0x3ff0_0000_i32.wrapping_sub(0x20_0000_i32.wrapping_shr(k.unsigned_abs())),
        );
        t - (e - r)
    } else {
        // t = 2^-k
        let t = with_hi(1.0, 0x3ff_i32.wrapping_sub(k) << 20);
        r - (e + t) + 1.0
    };
    add_exponent(y, k)
}

/// `log1p(x)` (`s_log1p.c`): `log(1 + x)`, with the rounding of `1 + x`
/// put back by a correction term.
pub(super) fn log1p(x: f64) -> f64 {
    let high = hi(x);
    let abs_high = high & 0x7fff_ffff;
    let mut k: i32 = 1;
    let (mut f, mut hu, mut c) = (0.0, 1_i32, 0.0);
    if high < 0x3FDA_827A {
        // x < 0.41422
        if abs_high >= 0x3ff0_0000 {
            // x <= -1
            return if x == -1.0 {
                f64::NEG_INFINITY
            } else {
                f64::NAN
            };
        }
        if abs_high < 0x3e20_0000 {
            // |x| < 2^-29
            return if abs_high < 0x3c90_0000 {
                x
            } else {
                x - x * x * 0.5
            };
        }
        if high > 0 || high <= 0xbfd2_bec3_u32.cast_signed() {
            k = 0;
            f = x;
        }
    }
    if high >= 0x7ff0_0000 {
        return x + x;
    }
    if k != 0 {
        let u = if high < 0x4340_0000 {
            let u = 1.0 + x;
            hu = hi(u);
            k = (hu >> 20).wrapping_sub(1023);
            c = if k > 0 { 1.0 - (u - x) } else { x - (u - 1.0) };
            c /= u;
            u
        } else {
            hu = hi(x);
            k = (hu >> 20).wrapping_sub(1023);
            x
        };
        hu &= 0x000f_ffff;
        let u = if hu < 0x6_a09e {
            with_hi(u, hu | 0x3ff0_0000)
        } else {
            k = k.wrapping_add(1);
            let u = with_hi(u, hu | 0x3fe0_0000);
            hu = 0x0010_0000_i32.wrapping_sub(hu) >> 2;
            u
        };
        f = u - 1.0;
    }
    let dk = f64::from(k);
    let hfsq = 0.5 * f * f;
    if hu == 0 {
        // |f| < 2^-20
        if f == 0.0 {
            return if k == 0 {
                0.0
            } else {
                dk * LN2_HI + (c + dk * LN2_LO)
            };
        }
        let r = hfsq * (1.0 - 0.666_666_666_666_666_6 * f);
        return if k == 0 {
            f - r
        } else {
            dk * LN2_HI - ((r - (dk * LN2_LO + c)) - f)
        };
    }
    let s = f / (2.0 + f);
    let z = s * s;
    let r = z * (LG1 + z * (LG2 + z * (LG3 + z * (LG4 + z * (LG5 + z * (LG6 + z * LG7))))));
    if k == 0 {
        f - (hfsq - s * (hfsq + r))
    } else {
        dk * LN2_HI - ((hfsq - (s * (hfsq + r) + (dk * LN2_LO + c))) - f)
    }
}

/// `cosh(x)` (`e_cosh.c`).
pub(super) fn cosh(x: f64) -> f64 {
    let high = hi(x) & 0x7fff_ffff;
    if high >= 0x7ff0_0000 {
        return x * x;
    }
    if high < 0x3fd6_2e43 {
        // |x| < 0.5 ln2
        let t = expm1(x.abs());
        let w = 1.0 + t;
        return if high < 0x3c80_0000 {
            w
        } else {
            1.0 + (t * t) / (w + w)
        };
    }
    if high < 0x4036_0000 {
        // |x| < 22
        let t = exp(x.abs());
        return 0.5 * t + 0.5 / t;
    }
    if high < 0x4086_2E42 {
        return 0.5 * exp(x.abs());
    }
    if high < 0x4086_33CE || (high == 0x4086_33CE && lo(x) <= 0x8fb9_f87d) {
        let w = exp(0.5 * x.abs());
        return (0.5 * w) * w;
    }
    f64::INFINITY
}

/// `sinh(x)` (`e_sinh.c`).
pub(super) fn sinh(x: f64) -> f64 {
    let signed = hi(x);
    let high = signed & 0x7fff_ffff;
    if high >= 0x7ff0_0000 {
        return x + x;
    }
    let h = if signed < 0 { -0.5 } else { 0.5 };
    if high < 0x4036_0000 {
        // |x| < 22
        if high < 0x3e30_0000 {
            return x;
        }
        let t = expm1(x.abs());
        return if high < 0x3ff0_0000 {
            h * (2.0 * t - t * t / (t + 1.0))
        } else {
            h * (t + t / (t + 1.0))
        };
    }
    if high < 0x4086_2E42 {
        return h * exp(x.abs());
    }
    if high < 0x4086_33CE || (high == 0x4086_33CE && lo(x) <= 0x8fb9_f87d) {
        let w = exp(0.5 * x.abs());
        return (h * w) * w;
    }
    x * f64::INFINITY
}

/// Whether `y` is not an integer (0), an odd one (1) or an even one (2).
fn integer_kind(y: f64) -> i32 {
    let high = hi(y) & 0x7fff_ffff;
    let low = lo(y);
    if high >= 0x4340_0000 {
        return 2;
    }
    if high < 0x3ff0_0000 {
        return 0;
    }
    let k = (high >> 20).wrapping_sub(0x3ff);
    if k > 20 {
        let shift = 52_i32.wrapping_sub(k).cast_unsigned();
        let j = low.wrapping_shr(shift);
        if j.wrapping_shl(shift) == low {
            return 2_i32.wrapping_sub((j & 1).cast_signed());
        }
    } else if low == 0 {
        let shift = 20_i32.wrapping_sub(k).cast_unsigned();
        let j = high.wrapping_shr(shift);
        if j.wrapping_shl(shift) == high {
            return 2_i32.wrapping_sub(j & 1);
        }
    }
    0
}

/// `log2(ax)` as a head with a clear low word and a tail, for a finite
/// positive `ax` (`e_pow.c`).
fn pow_log2(ax: f64) -> (f64, f64) {
    const TWO53: f64 = 9_007_199_254_740_992.0;
    const DP_H: [f64; 2] = [0.0, 0.584_962_487_220_764_2];
    const DP_L: [f64; 2] = [0.0, 1.350_039_202_129_749e-8];
    const L1: f64 = 0.599_999_999_999_994_6;
    const L2: f64 = 0.428_571_428_578_550_2;
    const L3: f64 = 0.333_333_329_818_377_43;
    const L4: f64 = 0.272_728_123_808_534;
    const L5: f64 = 0.230_660_745_775_561_75;
    const L6: f64 = 0.206_975_017_800_338_42;
    const CP: f64 = 0.961_796_693_925_975_6;
    const CP_H: f64 = 0.961_796_700_954_437_3;
    const CP_L: f64 = -7.028_461_650_952_758e-9;
    let mut ax = ax;
    let mut n: i32 = 0;
    let mut high = hi(ax);
    if high < 0x0010_0000 {
        ax *= TWO53;
        n = -53;
        high = hi(ax);
    }
    n = n.wrapping_add((high >> 20).wrapping_sub(0x3ff));
    let j = high & 0x000f_ffff;
    let mut high = j | 0x3ff0_0000;
    // The interval: |x| < sqrt(3/2), < sqrt(3), or above.
    let (k, base) = if j <= 0x3_988E {
        (0_i32, 1.0)
    } else if j < 0xB_B67A {
        (1, 1.5)
    } else {
        n = n.wrapping_add(1);
        high = high.wrapping_sub(0x0010_0000);
        (0, 1.0)
    };
    let at = usize::from(k == 1);
    let ax = with_hi(ax, high);
    // ss = s_h + s_l = (x - 1) / (x + 1) or (x - 1.5) / (x + 1.5)
    let u = ax - base;
    let v = 1.0 / (ax + base);
    let ss = u * v;
    let s_h = chop(ss);
    let t_h = with_hi(
        0.0,
        ((high >> 1) | 0x2000_0000)
            .wrapping_add(0x0008_0000)
            .wrapping_add(k << 18),
    );
    let t_l = ax - (t_h - base);
    let s_l = v * ((u - s_h * t_h) - s_h * t_l);
    let s2 = ss * ss;
    let mut r = s2 * s2 * (L1 + s2 * (L2 + s2 * (L3 + s2 * (L4 + s2 * (L5 + s2 * L6)))));
    r += s_l * (s_h + ss);
    let s2 = s_h * s_h;
    let t_h = chop(3.0 + s2 + r);
    let t_l = r - ((t_h - 3.0) - s2);
    let u = s_h * t_h;
    let v = s_l * t_h + t_l * ss;
    let p_h = chop(u + v);
    let p_l = v - (p_h - u);
    let z_h = CP_H * p_h;
    let z_l = CP_L * p_h + p_l * CP + DP_L[at];
    let t = f64::from(n);
    let t1 = chop(((z_h + z_l) + DP_H[at]) + t);
    let t2 = z_l - (((t1 - t) - DP_H[at]) - z_h);
    (t1, t2)
}

/// `pow(x, y)` (`e_pow.c`).
pub(super) fn pow(x: f64, y: f64) -> f64 {
    const HUGE: f64 = 1.0e300;
    const TINY: f64 = 1.0e-300;
    const LG2: f64 = std::f64::consts::LN_2;
    const LG2_H: f64 = 0.693_147_182_464_599_6;
    const LG2_L: f64 = -1.904_654_299_957_768e-9;
    const OVT: f64 = 8.008_566_259_537_294e-17;
    const IVLN2: f64 = std::f64::consts::LOG2_E;
    const IVLN2_H: f64 = 1.442_695_021_629_333_5;
    const IVLN2_L: f64 = 1.925_962_991_126_617_5e-8;
    let (hx, hy) = (hi(x), hi(y));
    let (lx, ly) = (lo(x), lo(y));
    let mut ix = hx & 0x7fff_ffff;
    let iy = hy & 0x7fff_ffff;
    if (iy.cast_unsigned() | ly) == 0 {
        return 1.0;
    }
    if x.is_nan() || y.is_nan() {
        return x + y;
    }
    let yisint = if hx < 0 { integer_kind(y) } else { 0 };
    if ly == 0 {
        if iy == 0x7ff0_0000 {
            return if (ix.wrapping_sub(0x3ff0_0000).cast_unsigned() | lx) == 0 {
                f64::NAN
            } else if ix >= 0x3ff0_0000 {
                if hy >= 0 { y } else { 0.0 }
            } else if hy < 0 {
                -y
            } else {
                0.0
            };
        }
        if iy == 0x3ff0_0000 {
            return if hy < 0 { 1.0 / x } else { x };
        }
        if hy == 0x4000_0000 {
            return x * x;
        }
        if hy == 0x3fe0_0000 && hx >= 0 {
            return x.sqrt();
        }
    }
    let ax = x.abs();
    if lx == 0 && (ix == 0x7ff0_0000 || ix == 0 || ix == 0x3ff0_0000) {
        // x is +-0, +-infinity or +-1.
        let mut z = if hy < 0 { 1.0 / ax } else { ax };
        if hx < 0 {
            if ix == 0x3ff0_0000 && yisint == 0 {
                z = f64::NAN;
            } else if yisint == 1 {
                z = -z;
            }
        }
        return z;
    }
    if hx < 0 && yisint == 0 {
        return f64::NAN;
    }
    let sign = if hx < 0 && yisint == 1 { -1.0 } else { 1.0 };
    let (t1, t2) = if iy > 0x41e0_0000 {
        // |y| > 2^31
        if iy > 0x43f0_0000 {
            if ix <= 0x3fef_ffff {
                return if hy < 0 { f64::INFINITY } else { 0.0 };
            }
            if ix >= 0x3ff0_0000 {
                return if hy > 0 { f64::INFINITY } else { 0.0 };
            }
        }
        if ix < 0x3fef_ffff {
            return if hy < 0 {
                sign * HUGE * HUGE
            } else {
                sign * TINY * TINY
            };
        }
        if ix > 0x3ff0_0000 {
            return if hy > 0 {
                sign * HUGE * HUGE
            } else {
                sign * TINY * TINY
            };
        }
        // |1 - x| <= 2^-20: a short series of log(x).
        let t = ax - 1.0;
        let w = (t * t) * (0.5 - t * (0.333_333_333_333_333_3 - t * 0.25));
        let u = IVLN2_H * t;
        let v = t * IVLN2_L - w * IVLN2;
        let t1 = chop(u + v);
        (t1, v - (t1 - u))
    } else {
        pow_log2(ax)
    };
    // y * log2(x), split so the product keeps its low bits.
    let y1 = chop(y);
    let p_l = (y - y1) * t1 + y * t2;
    let mut p_h = y1 * t1;
    let z = p_l + p_h;
    let j = hi(z);
    let low = lo(z);
    if j >= 0x4090_0000 {
        // z >= 1024
        if (j.wrapping_sub(0x4090_0000).cast_unsigned() | low) != 0 || p_l + OVT > z - p_h {
            return sign * HUGE * HUGE;
        }
    } else if (j & 0x7fff_ffff) >= 0x4090_cc00 {
        // z <= -1075
        if (j.cast_unsigned().wrapping_sub(0xc090_cc00) | low) != 0 || p_l <= z - p_h {
            return sign * TINY * TINY;
        }
    }
    // 2^(p_h + p_l)
    ix = j & 0x7fff_ffff;
    let mut k = (ix >> 20).wrapping_sub(0x3ff);
    let mut n: i32 = 0;
    if ix > 0x3fe0_0000 {
        n = j.wrapping_add(0x0010_0000 >> k.wrapping_add(1));
        k = ((n & 0x7fff_ffff) >> 20).wrapping_sub(0x3ff);
        let t = with_hi(0.0, n & !(0x000f_ffff >> k));
        n = ((n & 0x000f_ffff) | 0x0010_0000) >> 20_i32.wrapping_sub(k);
        if j < 0 {
            n = n.wrapping_neg();
        }
        p_h -= t;
    }
    let t = chop(p_l + p_h);
    let u = t * LG2_H;
    let v = (p_l - (t - p_h)) * LG2 + t * LG2_L;
    let z = u + v;
    let w = v - (z - u);
    let t = z * z;
    let t1 = z - t * (P1 + t * (P2 + t * (P3 + t * (P4 + t * P5))));
    let r = (z * t1) / (t1 - 2.0) - (w + z * w);
    let z = 1.0 - (r - z);
    if (hi(z).wrapping_add(n.wrapping_shl(20)) >> 20) <= 0 {
        sign * libm::scalbn(z, n)
    } else {
        sign * add_exponent(z, n)
    }
}

/// `cbrt(x)` (`s_cbrt.c`): a 23-bit estimate refined by one Newton step.
pub(super) fn cbrt(x: f64) -> f64 {
    const B1: i32 = 715_094_163;
    const B2: i32 = 696_219_795;
    const C: f64 = 5.428_571_428_571_428e-1;
    const D: f64 = -7.053_061_224_489_796e-1;
    const E: f64 = 1.414_285_714_285_714_4;
    const F: f64 = 1.607_142_857_142_857_2;
    const G: f64 = 3.571_428_571_428_571_5e-1;
    let high = hi(x);
    let negative = high < 0;
    let abs_high = high & 0x7fff_ffff;
    if abs_high >= 0x7ff0_0000 {
        return x + x;
    }
    if (abs_high.cast_unsigned() | lo(x)) == 0 {
        return x;
    }
    let x = with_hi(x, abs_high);
    let mut t = if abs_high < 0x0010_0000 {
        // Subnormal: scale by 2^54 first.
        let scaled = with_hi(0.0, 0x4350_0000) * x;
        with_hi(0.0, (hi(scaled) / 3).wrapping_add(B2))
    } else {
        with_hi(0.0, (abs_high / 3).wrapping_add(B1))
    };
    // A new cbrt to 23 bits.
    let r = t * t / x;
    let s = C + r * t;
    t *= G + F / (s + E + D / s);
    // Chop to 20 bits and make it larger than cbrt(x).
    t = f64::from_bits((t.to_bits() & 0xffff_ffff_0000_0000).wrapping_add(0x1_0000_0000));
    // One Newton step to 53 bits with error below 0.667 ulps.
    let s = t * t;
    let r = x / s;
    let w = t + t;
    let r = (r - t) / (w + r);
    t += t * r;
    if negative { -t } else { t }
}

/// `log(x)` (`e_log.c`): `log(2^k * (1 + f)) = k*ln2 + f - f*f/2 + ...` with
/// the argument reduced to `sqrt(2)/2 < 1 + f < sqrt(2)`.
pub(super) fn log(x: f64) -> f64 {
    const TWO54: f64 = 1.801_439_850_948_198_4e16;
    let mut x = x;
    let mut high = hi(x);
    let mut k: i32 = 0;
    if high < 0x0010_0000 {
        if ((high & 0x7fff_ffff).cast_unsigned() | lo(x)) == 0 {
            return f64::NEG_INFINITY;
        }
        if high < 0 {
            return f64::NAN;
        }
        k = k.wrapping_sub(54);
        x *= TWO54;
        high = hi(x);
    }
    if high >= 0x7ff0_0000 {
        return x + x;
    }
    k = k.wrapping_add((high >> 20).wrapping_sub(1023));
    high &= 0x000f_ffff;
    let i = high.wrapping_add(0x95f64) & 0x10_0000;
    let x = with_hi(x, high | (i ^ 0x3ff0_0000));
    k = k.wrapping_add(i >> 20);
    let f = x - 1.0;
    let dk = f64::from(k);
    if (0x000f_ffff & high.wrapping_add(2)) < 3 {
        if f == 0.0 {
            return if k == 0 {
                0.0
            } else {
                dk * LN2_HI + dk * LN2_LO
            };
        }
        let r = f * f * (0.5 - 0.333_333_333_333_333_3 * f);
        return if k == 0 {
            f - r
        } else {
            dk * LN2_HI - ((r - dk * LN2_LO) - f)
        };
    }
    let s = f / (2.0 + f);
    let z = s * s;
    let i = high.wrapping_sub(0x6147a);
    let w = z * z;
    let j = 0x6b851_i32.wrapping_sub(high);
    let t1 = w * (LG2 + w * (LG4 + w * LG6));
    let t2 = z * (LG1 + w * (LG3 + w * (LG5 + w * LG7)));
    let r = t2 + t1;
    if (i | j) > 0 {
        let hfsq = 0.5 * f * f;
        if k == 0 {
            f - (hfsq - s * (hfsq + r))
        } else {
            dk * LN2_HI - ((hfsq - (s * (hfsq + r) + dk * LN2_LO)) - f)
        }
    } else if k == 0 {
        f - s * (f - r)
    } else {
        dk * LN2_HI - ((s * (f - r) - dk * LN2_LO) - f)
    }
}

/// `log10(x)` (`e_log10.c`): `log10(2^k * m) = k*log10(2) + log(m)/ln(10)`.
pub(super) fn log10(x: f64) -> f64 {
    const TWO54: f64 = 1.801_439_850_948_198_4e16;
    const IVLN10: f64 = std::f64::consts::LOG10_E;
    const LOG10_2HI: f64 = 3.010_299_956_636_117_7e-1;
    const LOG10_2LO: f64 = 3.694_239_077_158_931e-13;
    let mut x = x;
    let mut high = hi(x);
    let mut k: i32 = 0;
    if high < 0x0010_0000 {
        // x < 2^-1022, or not positive.
        if ((high & 0x7fff_ffff).cast_unsigned() | lo(x)) == 0 {
            return f64::NEG_INFINITY;
        }
        if high < 0 {
            return f64::NAN;
        }
        k = k.wrapping_sub(54);
        x *= TWO54;
        high = hi(x);
    }
    if high >= 0x7ff0_0000 {
        return x + x;
    }
    k = k.wrapping_add((high >> 20).wrapping_sub(1023));
    let i = i32::from(k < 0);
    high = (high & 0x000f_ffff) | (0x3ff_i32.wrapping_sub(i) << 20);
    let y = f64::from(k.wrapping_add(i));
    let x = with_hi(x, high);
    let z = y * LOG10_2LO + IVLN10 * log(x);
    z + y * LOG10_2HI
}

/// `hypot(x, y)` (`e_hypot.c`): `sqrt(x*x + y*y)` without undue overflow
/// or underflow, with the squares expanded in pieces so the error stays
/// below one ulp.
pub(super) fn hypot(x: f64, y: f64) -> f64 {
    let (mut a, mut b) = (x, y);
    let mut ha = hi(a) & 0x7fff_ffff;
    let mut hb = hi(b) & 0x7fff_ffff;
    if hb > ha {
        std::mem::swap(&mut a, &mut b);
        std::mem::swap(&mut ha, &mut hb);
    }
    a = with_hi(a, ha);
    b = with_hi(b, hb);
    if ha.wrapping_sub(hb) > 0x3c0_0000 {
        // x/y > 2^60.
        return a + b;
    }
    let mut k: i32 = 0;
    if ha > 0x5f30_0000 {
        // a > 2^500.
        if ha >= 0x7ff0_0000 {
            // Infinity or NaN.
            let mut w = a + b;
            if ((ha & 0xf_ffff).cast_unsigned() | lo(a)) == 0 {
                w = a;
            }
            if ((hb ^ 0x7ff0_0000).cast_unsigned() | lo(b)) == 0 {
                w = b;
            }
            return w;
        }
        // Scale a and b by 2^-600.
        ha = ha.wrapping_sub(0x2580_0000);
        hb = hb.wrapping_sub(0x2580_0000);
        k = k.wrapping_add(600);
        a = with_hi(a, ha);
        b = with_hi(b, hb);
    }
    if hb < 0x20b0_0000 {
        // b < 2^-500.
        if hb <= 0x000f_ffff {
            // Subnormal b or 0.
            if (hb.cast_unsigned() | lo(b)) == 0 {
                return a;
            }
            let t1 = with_hi(0.0, 0x7fd0_0000); // 2^1022
            b *= t1;
            a *= t1;
            k = k.wrapping_sub(1022);
        } else {
            // Scale a and b by 2^600.
            ha = ha.wrapping_add(0x2580_0000);
            hb = hb.wrapping_add(0x2580_0000);
            k = k.wrapping_sub(600);
            a = with_hi(a, ha);
            b = with_hi(b, hb);
        }
    }
    // Medium-size a and b.
    let mut w = a - b;
    if w > b {
        let t1 = with_hi(0.0, ha);
        let t2 = a - t1;
        w = (t1 * t1 - (b * (-b) - t2 * (a + t1))).sqrt();
    } else {
        a += a;
        let y1 = with_hi(0.0, hb);
        let y2 = b - y1;
        let t1 = with_hi(0.0, ha.wrapping_add(0x0010_0000));
        let t2 = a - t1;
        w = (t1 * y1 - (w * (-w) - (t1 * y2 + t2 * b))).sqrt();
    }
    if k == 0 {
        w
    } else {
        with_hi(1.0, hi(1.0).wrapping_add(k << 20)) * w
    }
}

/// `acosh(x)` (`e_acosh.c`).
pub(super) fn acosh(x: f64) -> f64 {
    const LN2: f64 = std::f64::consts::LN_2;
    if x.is_nan() || x < 1.0 {
        return f64::NAN;
    }
    if x >= 268_435_456.0 {
        // x >= 2^28.
        return if x.is_infinite() { x + x } else { log(x) + LN2 };
    }
    if x == 1.0 {
        return 0.0;
    }
    if x > 2.0 {
        let t = x * x;
        return log(2.0 * x - 1.0 / (x + (t - 1.0).sqrt()));
    }
    let t = x - 1.0;
    log1p(t + (2.0 * t + t * t).sqrt())
}

/// `tanh(x)` (`s_tanh.c`).
pub(super) fn tanh(x: f64) -> f64 {
    let high = hi(x);
    let abs_high = high & 0x7fff_ffff;
    if abs_high >= 0x7ff0_0000 {
        // Infinity or NaN.
        return if high >= 0 {
            1.0 / x + 1.0
        } else {
            1.0 / x - 1.0
        };
    }
    let z = if abs_high < 0x4036_0000 {
        // |x| < 22.
        if abs_high < 0x3c80_0000 {
            return x * (1.0 + x);
        }
        if abs_high >= 0x3ff0_0000 {
            let t = expm1(2.0 * x.abs());
            1.0 - 2.0 / (t + 2.0)
        } else {
            let t = expm1(-2.0 * x.abs());
            -t / (t + 2.0)
        }
    } else {
        1.0 - 1.0e-300
    };
    if high >= 0 { z } else { -z }
}

/// `atan2(y, x)` (`e_atan2.c`): `atan(|y/x|)` placed in the quadrant by the
/// signs, with fdlibm's own rounding at the far end (`pi - (z - pi_lo)`),
/// which musl's `atan2` computes differently in the last bit.
pub(super) fn atan2(y: f64, x: f64) -> f64 {
    const TINY: f64 = 1.0e-300;
    use std::f64::consts::{FRAC_PI_2 as PI_O_2, FRAC_PI_4 as PI_O_4, PI};
    const PI_LO: f64 = 1.224_646_799_147_353_2e-16;
    if x.is_nan() || y.is_nan() {
        return x + y;
    }
    let (hx, hy) = (hi(x), hi(y));
    let (ax, ay) = (hx & 0x7fff_ffff, hy & 0x7fff_ffff);
    let (lx, ly) = (lo(x), lo(y));
    // x = 1.0
    if hx.wrapping_sub(0x3ff0_0000) == 0 && lx == 0 {
        return libm::atan(y);
    }
    // 2 * sign(x) + sign(y)
    let m = ((hy >> 31) & 1) | ((hx >> 30) & 2);
    // y = 0
    if ay == 0 && ly == 0 {
        return match m {
            0 | 1 => y,
            2 => PI + TINY,
            _ => -PI - TINY,
        };
    }
    // x = 0
    if ax == 0 && lx == 0 {
        return if hy < 0 {
            -PI_O_2 - TINY
        } else {
            PI_O_2 + TINY
        };
    }
    // x is infinite
    if ax == 0x7ff0_0000 {
        return if ay == 0x7ff0_0000 {
            match m {
                0 => PI_O_4 + TINY,
                1 => -PI_O_4 - TINY,
                2 => 3.0 * PI_O_4 + TINY,
                _ => -3.0 * PI_O_4 - TINY,
            }
        } else {
            match m {
                0 => 0.0,
                1 => -0.0,
                2 => PI + TINY,
                _ => -PI - TINY,
            }
        };
    }
    // y is infinite
    if ay == 0x7ff0_0000 {
        return if hy < 0 {
            -PI_O_2 - TINY
        } else {
            PI_O_2 + TINY
        };
    }
    // y / x
    let k = ay.wrapping_sub(ax) >> 20;
    let z = if k > 60 {
        PI_O_2 + 0.5 * PI_LO
    } else if hx < 0 && k < -60 {
        0.0
    } else {
        libm::atan((y / x).abs())
    };
    match m {
        0 => z,
        1 => -z,
        2 => PI - (z - PI_LO),
        _ => (z - PI_LO) - PI,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn special_values_and_ranges() {
        assert_eq!(
            (cbrt(0.0), cbrt(-27.0), cbrt(f64::INFINITY)),
            (0.0, -3.0, f64::INFINITY)
        );
        assert!(cbrt(f64::NAN).is_nan());
        assert!((cbrt(5e-324) - 1.7031839360032603e-108).abs() < 1e-120);
        assert_eq!(
            (log10(0.0), log10(1000.0), log10(f64::INFINITY)),
            (f64::NEG_INFINITY, 3.0, f64::INFINITY)
        );
        assert_eq!(log(1.0), 0.0);
        assert_eq!(log(0.01), -4.605_170_185_988_091);
        assert_eq!(
            (log(0.0), log(f64::INFINITY)),
            (f64::NEG_INFINITY, f64::INFINITY)
        );
        assert!(log(-1.0).is_nan());
        // Spark 4.2.0 (`StrictMath.log`) on every branch of `e_log.c`: a
        // subnormal, near one, either side of sqrt(2)/2 and 2, the largest
        // finite value, -0.0, NaN and -inf.
        for (x, want) in [
            (0.5, -std::f64::consts::LN_2),
            (4.9e-324, -744.440_071_921_381_2),
            (1.0e-310, -713.801_378_828_154_2),
            (2.5e-300, -689.859_237_166_339_5),
            (1.000_000_1, 9.999_999_505_838_704e-8),
            (0.999_999_9, -1.000_000_049_473_647_4e-7),
            (1.797_693_134_862_315_7e308, 709.782_712_893_384),
            (10.0, std::f64::consts::LN_10),
            (3.0, 1.098_612_288_668_109_6),
            (0.75, -0.287_682_072_451_780_9),
            (1.5, 0.405_465_108_108_164_4),
        ] {
            assert_eq!(log(x), want, "log({x})");
        }
        assert_eq!(log(-0.0), f64::NEG_INFINITY);
        assert!(log(f64::NAN).is_nan() && log(f64::NEG_INFINITY).is_nan());
        assert!(log10(-1.0).is_nan() && log10(f64::NAN).is_nan());
        assert!((log10(5e-324) + 323.306_215_343_115_9).abs() < 1e-9);
        assert_eq!(
            (hypot(3.0, 4.0), hypot(0.0, -5.0), hypot(1e-320, 0.0)),
            (5.0, 5.0, 1e-320)
        );
        assert_eq!(hypot(f64::NAN, f64::INFINITY), f64::INFINITY);
        assert!(hypot(f64::NAN, 1.0).is_nan());
        assert_eq!(hypot(1e300, 1e300), 1e300 * std::f64::consts::SQRT_2);
        assert!((hypot(3e-300, 4e-300) - 5e-300).abs() < 1e-312);
        assert!((hypot(3e-320, 4e-320) - 5e-320).abs() < 1e-322);
        assert_eq!(hypot(1e30, 1.0), 1e30);
        assert!((hypot(1e10, 1e9) - 1.004_987_562_112_089e10).abs() < 1e-4);
        assert!(acosh(0.5).is_nan() && acosh(f64::NAN).is_nan());
        assert_eq!((acosh(1.0), acosh(f64::INFINITY)), (0.0, f64::INFINITY));
        assert!((acosh(1.5) - 0.962_423_650_119_206_9).abs() < 1e-15);
        assert!((acosh(3.0) - 1.762_747_174_039_086).abs() < 1e-15);
        assert!((acosh(1e9) - 21.416_413_017_506_36).abs() < 1e-12);
        assert_eq!(
            (tanh(0.0), tanh(f64::INFINITY), tanh(f64::NEG_INFINITY)),
            (0.0, 1.0, -1.0)
        );
        assert!(tanh(f64::NAN).is_nan());
        assert_eq!((tanh(1e-300), tanh(50.0), tanh(-50.0)), (1e-300, 1.0, -1.0));
        assert!((tanh(0.5) - 0.462_117_157_260_009_8).abs() < 1e-16);
        assert!((tanh(2.0) - 0.964_027_580_075_816_9).abs() < 1e-16);
    }
}
