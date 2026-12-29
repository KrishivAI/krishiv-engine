// SPDX-License-Identifier: Apache-2.0
//! `sin`, `cos` and `tan` as `HotSpot` computes `java.lang.Math`'s, per CPU.
//!
//! On x86-64 the JVM does not call fdlibm: its intrinsics are Intel's LIBM
//! routines, which Intel also gave to Android's bionic under the BSD-3 licence
//! (`intel_trig/*.s`, see the repository `NOTICE`). The results match
//! `Math.sin`/`cos`/`tan` of JDK 21 bit for bit on 5,000,000 inputs per
//! function. The routines need SSE2 only: the two SSE3 `movddup` forms in the
//! originals are written as `unpcklpd`, which does the same to registers.
//! On aarch64 `sin` and `cos` are `aarch64_trig` and `tan` is
//! `libm`'s; other CPUs use `libm` (fdlibm's algorithms).

#[cfg(all(target_arch = "x86_64", not(miri)))]
mod intel {
    std::arch::global_asm!(include_str!("intel_trig/sin.s"), options(att_syntax, raw));
    std::arch::global_asm!(include_str!("intel_trig/cos.s"), options(att_syntax, raw));
    std::arch::global_asm!(include_str!("intel_trig/tan.s"), options(att_syntax, raw));

    // SAFETY: each symbol is defined above as a System V function from f64
    // (xmm0) to f64 (xmm0). It reads only its constant tables and 16 bytes of
    // stack it reserves, restores rbx, calls nothing and accepts every bit
    // pattern, so calling it is safe. `sysv64` keeps that true on Windows.
    unsafe extern "sysv64" {
        pub(super) safe fn krishiv_intel_sin(x: f64) -> f64;
        pub(super) safe fn krishiv_intel_cos(x: f64) -> f64;
        pub(super) safe fn krishiv_intel_tan(x: f64) -> f64;
    }
}

macro_rules! trig {
    ($($name:ident, $intel:ident, $aarch64:path;)*) => {$(
        /// The JVM's `Math` function of the same name.
        pub(super) fn $name(x: f64) -> f64 {
            #[cfg(all(target_arch = "x86_64", not(miri)))]
            {
                intel::$intel(x)
            }
            #[cfg(target_arch = "aarch64")]
            {
                $aarch64(x)
            }
            #[cfg(not(any(
                all(target_arch = "x86_64", not(miri)),
                target_arch = "aarch64"
            )))]
            {
                libm::$name(x)
            }
        }
    )*};
}

trig! {
    sin, krishiv_intel_sin, super::aarch64_trig::sin;
    cos, krishiv_intel_cos, super::aarch64_trig::cos;
    tan, krishiv_intel_tan, libm::tan;
}
