// SPDX-License-Identifier: Apache-2.0
//! `sin`, `cos`, `tan`, `cot`, `csc` and `sec` against the JVM's `Math` on
//! x86-64, bit for bit. Spark calls `Math`, whose x86-64 intrinsics are not
//! fdlibm, so the data holds inputs where the two disagree. The full
//! comparison on 5,000,000 inputs is `tests/math_exact.rs`.
#![cfg(all(target_arch = "x86_64", not(miri)))]

use krishiv_kernels::SparkVersion;
use krishiv_kernels::math::UnaryFn;

#[test]
fn trig_matches_the_jvm_on_x86_64() {
    let data = include_str!("data/trig_jdk21_x86_64.tsv");
    let mut rows = 0;
    for line in data.lines().filter(|l| !l.starts_with('#')) {
        let mut cols = line
            .split('\t')
            .map(|c| f64::from_bits(u64::from_str_radix(c, 16).expect("hex")));
        let mut next = || cols.next().expect("four columns");
        let (x, sin, cos, tan) = (next(), next(), next(), next());
        for (f, want) in [
            (UnaryFn::Sin, sin),
            (UnaryFn::Cos, cos),
            (UnaryFn::Tan, tan),
            (UnaryFn::Csc, 1.0 / sin),
            (UnaryFn::Sec, 1.0 / cos),
            (UnaryFn::Cot, 1.0 / tan),
        ] {
            let got = f.apply(x, SparkVersion::V4_2).expect("never NULL");
            assert!(
                got.to_bits() == want.to_bits() || (got.is_nan() && want.is_nan()),
                "{f:?}({x:e}): {got:e}, the JVM gives {want:e}"
            );
        }
        rows += 1;
    }
    assert!(rows > 500, "{rows} rows");
}
