// SPDX-License-Identifier: Apache-2.0
//! Report: every unary math function against the JVM's answers, bit for bit.
//!
//! `tests/scripts/math_exact/` makes the inputs (`gen_inputs.py`) and the JVM's answers
//! (`run_oracle.sh`, `java.lang.Math` inside a pinned Spark image). This test reads them from
//! `MATH_EXACT_DIR` (`inputs.bin` and `out/<fn>.bin`, little-endian u64 bit patterns), counts per
//! function the inputs that differ and the largest distance in ULPs, and prints one line each.
//! `MATH_EXACT_MAX` (default: no gate) fails the test when a function differs on more inputs
//! than listed, `fn=count,fn=count`; a function not listed may differ on none, except the
//! `strict_*` rows, which compare Spark's `Math` function to `StrictMath`. Two NaNs match; a NULL result matches a NaN or an infinity
//! the JVM gave for an input outside the domain.
//!
//! Not run under Miri (files) and ignored unless `MATH_EXACT_DIR` is set.
#![cfg(not(miri))]

use std::path::PathBuf;

use krishiv_kernels::SparkVersion;
use krishiv_kernels::math::{BinaryFn, UnaryFn};

const FNS: &[(&str, UnaryFn)] = &[
    ("sin", UnaryFn::Sin),
    ("cos", UnaryFn::Cos),
    ("tan", UnaryFn::Tan),
    ("asin", UnaryFn::Asin),
    ("acos", UnaryFn::Acos),
    ("atan", UnaryFn::Atan),
    ("sinh", UnaryFn::Sinh),
    ("cosh", UnaryFn::Cosh),
    ("tanh", UnaryFn::Tanh),
    ("exp", UnaryFn::Exp),
    ("expm1", UnaryFn::Expm1),
    ("log", UnaryFn::Ln),
    ("log10", UnaryFn::Log10),
    ("log1p", UnaryFn::Log1p),
    ("cbrt", UnaryFn::Cbrt),
    ("sqrt", UnaryFn::Sqrt),
    ("rint", UnaryFn::Rint),
    ("log2", UnaryFn::Log2),
    ("asinh", UnaryFn::Asinh),
    ("acosh", UnaryFn::Acosh),
    ("atanh", UnaryFn::Atanh),
    ("cot", UnaryFn::Cot),
    ("csc", UnaryFn::Csc),
    ("sec", UnaryFn::Sec),
    ("degrees", UnaryFn::Degrees),
    ("radians", UnaryFn::Radians),
    ("signum", UnaryFn::Signum),
    ("strict_sin", UnaryFn::Sin),
    ("strict_cos", UnaryFn::Cos),
    ("strict_tan", UnaryFn::Tan),
    ("strict_asin", UnaryFn::Asin),
    ("strict_acos", UnaryFn::Acos),
    ("strict_atan", UnaryFn::Atan),
    ("strict_sinh", UnaryFn::Sinh),
    ("strict_cosh", UnaryFn::Cosh),
    ("strict_tanh", UnaryFn::Tanh),
    ("strict_cbrt", UnaryFn::Cbrt),
];

const BINARY: &[(&str, BinaryFn)] = &[
    ("pow", BinaryFn::Pow),
    ("atan2", BinaryFn::Atan2),
    ("hypot", BinaryFn::Hypot),
    ("logarithm", BinaryFn::Log),
    ("strict_atan2", BinaryFn::Atan2),
    ("strict_hypot", BinaryFn::Hypot),
];

fn read_u64s(path: &PathBuf) -> std::io::Result<Vec<u64>> {
    let bytes = std::fs::read(path)?;
    Ok(bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect())
}

/// Distance in representable doubles; `u64::MAX` when the two cannot be compared.
fn ulp(a: f64, b: f64) -> u64 {
    let key = |x: f64| {
        let i = x.to_bits() as i64;
        if i < 0 { i64::MIN - i } else { i }
    };
    key(a).abs_diff(key(b))
}

#[test]
fn math_functions_match_the_jvm() {
    let Ok(dir) = std::env::var("MATH_EXACT_DIR") else {
        eprintln!("MATH_EXACT_DIR not set: skipped");
        return;
    };
    let dir = PathBuf::from(dir);
    let inputs = read_u64s(&dir.join("inputs.bin")).expect("inputs.bin");
    let version = SparkVersion::V4_2;
    let max = std::env::var("MATH_EXACT_MAX").ok();
    let gate: std::collections::HashMap<&str, u64> = max
        .iter()
        .flat_map(|m| m.split(','))
        .filter_map(|kv| kv.split_once('='))
        .filter_map(|(k, v)| Some((k, v.parse().ok()?)))
        .collect();
    let pairs = read_u64s(&dir.join("pairs.bin")).expect("pairs.bin");
    let pairs = pairs.as_chunks::<2>().0;
    let answers =
        |name: &str| read_u64s(&dir.join("out").join(format!("{name}.bin"))).expect("answer file");
    let mut failed = Vec::new();
    let mut check = |name: &str, rows: &mut dyn Iterator<Item = (String, Option<f64>, u64)>| {
        let (mut n, mut diff, mut max_ulp, mut first) = (0_u64, 0_u64, 0_u64, None);
        for (input, got, wb) in rows {
            n += 1;
            let w = f64::from_bits(wb);
            let same = match got {
                Some(g) => g.to_bits() == wb || (g.is_nan() && w.is_nan()),
                None => w.is_nan() || w.is_infinite(),
            };
            if !same {
                diff += 1;
                if let Some(g) = got {
                    max_ulp = max_ulp.max(ulp(g, w));
                }
                first.get_or_insert((input, got, w));
            }
        }
        println!("{name}: {diff} of {n} differ, max {max_ulp} ulp, first {first:?}");
        let unlisted = (max.is_some() && !name.starts_with("strict_")).then_some(0);
        if let Some(allowed) = gate.get(name).copied().or(unlisted)
            && diff > allowed
        {
            failed.push(format!("{name}: {diff} > {allowed}"));
        }
    };
    for (name, f) in FNS {
        let want = answers(name);
        assert_eq!(want.len(), inputs.len(), "{name}: answer count");
        check(
            name,
            &mut inputs.iter().zip(want).map(|(&xb, wb)| {
                let x = f64::from_bits(xb);
                (format!("{x:e}"), f.apply(x, version), wb)
            }),
        );
    }
    for (name, f) in BINARY {
        let want = answers(name);
        assert_eq!(want.len(), pairs.len(), "{name}: answer count");
        check(
            name,
            &mut pairs.iter().zip(want).map(|(&[xb, yb], wb)| {
                let (x, y) = (f64::from_bits(xb), f64::from_bits(yb));
                // Spark's `log(base, x)` is NULL for a base or x that is not
                // positive; the JVM side cannot write a NULL.
                let null = *name == "logarithm" && (x <= 0.0 || y <= 0.0);
                let wb = if null { f64::NAN.to_bits() } else { wb };
                (format!("({x:e}, {y:e})"), f.apply(x, y), wb)
            }),
        );
    }
    assert!(
        failed.is_empty(),
        "more differences than allowed: {failed:?}"
    );
}
