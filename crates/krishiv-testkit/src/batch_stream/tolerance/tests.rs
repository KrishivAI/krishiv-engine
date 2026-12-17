// SPDX-License-Identifier: Apache-2.0
//! Tests of the floating-point tolerance: the bound itself, the multiset pairing, and the bound held by Spark-order
//! summation against the exact incremental accumulator over retraction-heavy random data.

use krishiv_kernels::float_sum::ExactSum;

use super::*;

fn row(cells: &[&str]) -> Row {
    cells.iter().map(|c| Some((*c).to_owned())).collect()
}

/// `SplitMix64`, so the test needs no random-number dependency and every run sees the same data.
struct Mix(u64);

impl Mix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn value(&mut self) -> f64 {
        let r = self.next();
        #[expect(clippy::cast_precision_loss, reason = "a random mantissa in [1, 2)")]
        let m = 1.0 + (r >> 11) as f64 / 9_007_199_254_740_992.0;
        let sign = if r & 1 == 0 { 1.0 } else { -1.0 };
        let scale = match r % 5 {
            0 => 1e300,
            1 => 1e-300,
            2 => 1e10,
            3 => 1.0,
            _ => 1e-5,
        };
        sign * m * scale
    }
}

#[test]
fn non_finite_values_compare_exactly() {
    let t = FloatTolerance::summation(10, 1e300);
    assert!(t.accepts_values(f64::NAN, f64::NAN));
    assert!(!t.accepts_values(f64::NAN, 1.0));
    assert!(t.accepts_values(f64::INFINITY, f64::INFINITY));
    assert!(!t.accepts_values(f64::INFINITY, f64::NEG_INFINITY));
    assert!(!t.accepts_values(f64::INFINITY, f64::MAX));
    assert!(t.accepts(Some("NaN"), Some("NaN")));
    assert!(t.accepts(Some("Infinity"), Some("Infinity")));
    assert!(!t.accepts(Some("-Infinity"), Some("Infinity")));
}

#[test]
fn nulls_and_text_compare_exactly() {
    let t = FloatTolerance::summation(1, 0.0);
    assert!(t.accepts(None, None));
    assert!(!t.accepts(None, Some("1.0")));
    assert!(!t.accepts(Some("abc"), Some("abd")));
    assert!(t.accepts(Some("abc"), Some("abc")));
    assert!(t.accepts(Some("-0.0"), Some("0.0")));
}

#[test]
fn bound_is_ulps_without_terms_and_grows_with_abs_sum() {
    let t = FloatTolerance::summation(0, 0.0);
    let one_ulp = 1.0f64.next_up() - 1.0;
    assert!(t.accepts_values(1.0, 1.0 + 4.0 * one_ulp));
    assert!(!t.accepts_values(1.0, 1.0 + 8.0 * one_ulp));
    // 1e6 terms of magnitude 1: gamma * S ~ 1.1e-4.
    let t = FloatTolerance::summation(1_000_000, 1_000_000.0);
    assert!(t.accepts_values(0.0, 1e-4));
    assert!(!t.accepts_values(0.0, 1e-3));
}

#[test]
fn gamma_is_infinite_once_n_u_reaches_one() {
    assert!(
        FloatTolerance::summation(1 << 53, 1.0)
            .gamma()
            .is_infinite()
    );
    assert!(
        FloatTolerance::summation((1 << 53) - 1, 1.0)
            .gamma()
            .is_finite()
    );
}

#[test]
fn rows_pair_on_exact_cells_and_tolerant_floats() {
    let cols = [
        ColumnCompare::Exact,
        ColumnCompare::Float(FloatTolerance::summation(3, 3.0)),
    ];
    let batch = vec![
        row(&["a", "0.30000000000000004"]),
        row(&["b", "1.0"]),
        row(&["b", "1.0"]),
    ];
    let stream = vec![
        row(&["b", "1.0"]),
        row(&["a", "0.3"]),
        row(&["b", "1.0000000000000002"]),
    ];
    assert!(multiset_diff_with(&batch, &stream, &cols).is_empty());
    // The same rows compared exactly differ.
    assert!(!multiset_diff(&batch, &stream).is_empty());
    assert!(!multiset_diff_with(&batch, &stream, &[]).is_empty());
}

#[test]
fn a_different_key_or_a_far_value_is_a_mismatch() {
    let cols = [
        ColumnCompare::Exact,
        ColumnCompare::Float(FloatTolerance::summation(3, 3.0)),
    ];
    let batch = vec![row(&["a", "0.3"]), row(&["c", "2.0"])];
    let stream = vec![row(&["b", "0.3"]), row(&["c", "2.5"])];
    let diff = multiset_diff_with(&batch, &stream, &cols);
    assert_eq!(
        diff.only_in_batch,
        vec![(row(&["a", "0.3"]), 1), (row(&["c", "2.0"]), 1)]
    );
    assert_eq!(
        diff.only_in_stream,
        vec![(row(&["b", "0.3"]), 1), (row(&["c", "2.5"]), 1)]
    );
    // A row of another width never pairs, and a NULL float pairs only with NULL.
    let diff = multiset_diff_with(&[row(&["a", "1.0"])], &[row(&["a", "1.0", "x"])], &cols);
    assert!(!diff.is_empty());
    let diff = multiset_diff_with(
        &[vec![Some("a".into()), None]],
        &[row(&["a", "0.0"])],
        &cols,
    );
    assert!(!diff.is_empty());
}

/// Spark's batch SUM (left to right, one rounding per add) against the incremental exact accumulator fed every
/// value plus inserts that are later deleted: the tolerance accepts every group, and rejects a stream that lost a
/// term larger than the bound.
#[test]
fn spark_order_sum_is_within_tolerance_of_the_incremental_exact_sum() {
    let mut mix = Mix(0x5EED_0049);
    for group in 0..200 {
        let n = 1 + usize::try_from(mix.next() % 300).unwrap_or(0);
        let values: Vec<f64> = (0..n).map(|_| mix.value()).collect();
        let batch: f64 = values.iter().fold(0.0, |acc, v| acc + v);
        let mut exact = ExactSum::new();
        for v in &values {
            assert!(exact.add(*v, 1).is_ok());
            let noise = mix.value();
            assert!(exact.add(noise, 3).is_ok());
            assert!(exact.add(noise, -3).is_ok());
        }
        let stream = exact.value();
        let abs_sum: f64 = values.iter().map(|v| v.abs()).sum();
        let t = FloatTolerance::summation(
            u64::try_from(n).unwrap_or(u64::MAX),
            abs_sum * (1.0 + 1e-12),
        );
        assert!(
            t.accepts_values(batch, stream),
            "group {group}: batch {batch:e} stream {stream:e} bound {:e}",
            t.bound(batch, stream)
        );
        let avg_t = FloatTolerance::summation(t.terms, t.abs_sum / values.len() as f64);
        let (ba, sa) = (batch / values.len() as f64, exact.avg().unwrap_or(f64::NAN));
        assert!(
            avg_t.accepts_values(ba, sa),
            "group {group}: avg {ba:e} vs {sa:e}"
        );
        // Planted bug: the stream drops its largest term.
        let Some(big) = values
            .iter()
            .copied()
            .max_by(|a, b| a.abs().total_cmp(&b.abs()))
        else {
            continue;
        };
        if big.abs() > 2.0 * t.bound(batch, stream) {
            assert!(exact.add(big, -1).is_ok());
            assert!(
                !t.accepts_values(batch, exact.value()),
                "group {group}: lost term accepted"
            );
        }
    }
}

/// The stated exception (module doc): Spark's left-to-right sum overflows and stays `Infinity`, the exact
/// accumulator gives the finite exact sum, and the tolerance rejects the pair. The insert-only compensated sum
/// keeps Spark's overflow and is accepted.
#[test]
fn overflow_then_cancel_is_a_reported_difference() {
    let values = [f64::MAX, f64::MAX, -f64::MAX];
    let batch: f64 = values.iter().fold(0.0, |acc, v| acc + v);
    assert_eq!(batch, f64::INFINITY);
    let mut exact = ExactSum::new();
    let mut compensated = krishiv_kernels::float_sum::CompensatedSum::new();
    for v in values {
        assert!(exact.add(v, 1).is_ok());
        assert!(compensated.add(v, 1).is_ok());
    }
    assert_eq!(exact.value(), f64::MAX);
    let t = FloatTolerance::summation(3, f64::INFINITY);
    assert!(!t.accepts_values(batch, exact.value()));
    assert!(t.accepts_values(batch, compensated.value()));
}
