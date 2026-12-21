// SPDX-License-Identifier: Apache-2.0
//! Report: every unary math function against the JVM's answers, bit for bit.
//!
//! `tests/scripts/math_exact/` makes the inputs (`gen_inputs.py`) and the JVM's answers
//! (`run_oracle.sh`, `java.lang.Math` inside a pinned Spark image). This test reads them from
//! `MATH_EXACT_DIR` (`inputs.bin` and `out/<fn>.bin`, little-endian u64 bit patterns), counts per
//! function the inputs that differ and the largest distance in ULPs, and prints one line each.
//! `MATH_EXACT_MAX` (default: no gate) fails the test when a function differs on more inputs
//! than listed, `fn=count,fn=count`. Two NaNs match; a NULL result matches a NaN or an infinity
//! the JVM gave for an input outside the domain.
//!
//! Not run under Miri (files) and ignored unless `MATH_EXACT_DIR` is set.
#![cfg(not(miri))]

use std::path::PathBuf;

use krishiv_kernels::SparkVersion;
use krishiv_kernels::math::UnaryFn;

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
    let gate: std::collections::HashMap<String, u64> = std::env::var("MATH_EXACT_MAX")
        .unwrap_or_default()
        .split(',')
        .filter_map(|kv| kv.split_once('='))
        .filter_map(|(k, v)| Some((k.to_owned(), v.parse().ok()?)))
        .collect();
    let mut failed = Vec::new();
    for (name, f) in FNS {
        let want = read_u64s(&dir.join("out").join(format!("{name}.bin"))).expect("answer file");
        assert_eq!(want.len(), inputs.len(), "{name}: answer count");
        let (mut diff, mut max_ulp, mut first) = (0_u64, 0_u64, None);
        for (&xb, &wb) in inputs.iter().zip(&want) {
            let w = f64::from_bits(wb);
            let got = f.apply(f64::from_bits(xb), version);
            let same = match got {
                Some(g) => g.to_bits() == wb || (g.is_nan() && w.is_nan()),
                None => w.is_nan() || w.is_infinite(),
            };
            if !same {
                diff += 1;
                if let Some(g) = got {
                    max_ulp = max_ulp.max(ulp(g, w));
                }
                first.get_or_insert((f64::from_bits(xb), got, w));
            }
        }
        println!(
            "{name}: {diff} of {} differ, max {max_ulp} ulp, first {first:?}",
            inputs.len()
        );
        if let Some(&allowed) = gate.get(*name)
            && diff > allowed
        {
            failed.push(format!("{name}: {diff} > {allowed}"));
        }
    }
    assert!(
        failed.is_empty(),
        "more differences than allowed: {failed:?}"
    );
}
