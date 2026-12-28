// SPDX-License-Identifier: Apache-2.0
//! Tests of the k-means kernel.
#![expect(
    clippy::arithmetic_side_effects,
    reason = "small fixed sizes in test data"
)]

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

fn opts(k: usize) -> KMeansOptions {
    KMeansOptions {
        k,
        iterations: 10,
        seed: 7,
        spherical: false,
        threads: NonZeroUsize::MIN,
    }
}

fn never() -> bool {
    false
}

/// `rows` rows around `groups` far-apart centers.
fn grouped(rows: usize, dim: usize, groups: usize, seed: u64) -> Vec<f32> {
    let mut rng = Rng(seed);
    let centers: Vec<f32> = (0..groups * dim)
        .map(|_| narrow(rng.unit() * 20.0 - 10.0))
        .collect();
    (0..rows)
        .flat_map(|r| {
            let g = (r % groups) * dim;
            centers[g..g + dim].to_vec()
        })
        .map(|c| c + narrow(rng.unit() * 0.2 - 0.1))
        .collect()
}

fn bits(v: &[f32]) -> Vec<u32> {
    v.iter().map(|x| x.to_bits()).collect()
}

/// The distance in `f64`, one value at a time.
fn plain(a: &[f32], b: &[f32]) -> f64 {
    a.iter()
        .zip(b)
        .map(|(&x, &y)| (f64::from(x) - f64::from(y)).powi(2))
        .sum()
}

#[test]
fn threads_do_not_change_a_bit() {
    let data = grouped(5_003, 19, 40, 1);
    for spherical in [false, true] {
        let mut data = data.clone();
        if spherical {
            data.as_chunks_mut::<19>()
                .0
                .iter_mut()
                .for_each(|r| assert!(normalize(r)));
        }
        let o = KMeansOptions {
            spherical,
            ..opts(71)
        };
        let one = train(&data, 19, &o, &never).unwrap();
        assert_eq!(one.len(), 71 * 19);
        for threads in [2, 3, 8, 200] {
            let o = KMeansOptions {
                threads: NonZeroUsize::new(threads).unwrap(),
                ..o
            };
            let many = train(&data, 19, &o, &never).unwrap();
            assert_eq!(bits(&one), bits(&many), "{threads} threads");
        }
    }
}

#[test]
fn far_groups_get_a_list_each() {
    let (dim, groups) = (8, 12);
    let data = grouped(1_200, dim, groups, 3);
    let c = train(&data, dim, &opts(groups), &never).unwrap();
    let mut lists = vec![0; 1_200];
    assign(&data, dim, &c, &mut lists);
    for (r, l) in lists.iter().enumerate() {
        assert_eq!(*l, lists[r % groups], "row {r}");
    }
    let mut seen: Vec<u32> = lists[..groups].to_vec();
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen.len(), groups);
}

#[test]
fn assign_finds_a_nearest_centroid() {
    for dim in [1, 3, 15, 16, 17, 64] {
        let data = grouped(300, dim, 30, 5);
        let centroids = grouped(23, dim, 23, 6);
        let mut lists = vec![0; 300];
        assign(&data, dim, &centroids, &mut lists);
        for (row, &l) in data.chunks_exact(dim).zip(&lists) {
            let all: Vec<f64> = centroids.chunks_exact(dim).map(|c| plain(row, c)).collect();
            let best = all.iter().copied().fold(f64::INFINITY, f64::min);
            // The lanes round differently, so a near tie may go either way.
            assert!(all[l as usize] <= best * (1.0 + 1e-5) + 1e-9, "dim {dim}");
        }
    }
}

#[test]
fn equal_distances_go_to_the_first_centroid_and_nan_to_zero() {
    let mut lists = [9; 3];
    assign(&[1.0, 5.0, f32::NAN], 1, &[5.0, 0.0, 2.0, 5.0], &mut lists);
    assert_eq!(lists, [1, 0, 0]);
    // No dimensions: nothing to compare, nothing written.
    let mut lists = [9];
    assign(&[], 0, &[], &mut lists);
    assert_eq!(lists, [9]);
}

#[test]
fn an_empty_list_takes_the_farthest_row_of_the_largest_list() {
    // List 0 has four rows, the farthest is row 2; list 1 has two; 2 is empty.
    let mut lists = [0, 0, 0, 1, 1, 0];
    let mut dists = [1.0, 2.0, 5.0, 9.0, 8.0, 5.0];
    assert_eq!(
        fill_empty(&mut lists, &mut dists, 3, &never).unwrap(),
        [3, 2, 1]
    );
    assert_eq!(lists, [0, 0, 2, 1, 1, 0]);
    // Two empty lists: both from list 0, the farthest row first.
    let mut lists = [0, 0, 0, 0];
    let mut dists = [1.0, 2.0, 5.0, 0.0];
    assert_eq!(
        fill_empty(&mut lists, &mut dists, 3, &never).unwrap(),
        [2, 1, 1]
    );
    assert_eq!(lists, [0, 2, 1, 0]);
    // The largest list has all rows on its centroid: the next one gives.
    let mut lists = [0, 0, 0, 1, 1];
    let mut dists = [0.0, 0.0, 0.0, 1.0, 2.0];
    assert_eq!(
        fill_empty(&mut lists, &mut dists, 3, &never).unwrap(),
        [3, 1, 1]
    );
    assert_eq!(lists, [0, 0, 0, 1, 2]);
}

#[test]
fn no_list_stays_empty_while_rows_differ() {
    // Far outliers make plain k-means lose lists.
    let mut data = grouped(400, 4, 3, 9);
    data.extend([1e6, 1e6, 1e6, 1e6]);
    let c = train(&data, 4, &opts(60), &never).unwrap();
    let mut lists = vec![0; 401];
    assign(&data, 4, &c, &mut lists);
    lists.sort_unstable();
    lists.dedup();
    assert!(lists.len() >= 55, "{} of 60 lists used", lists.len());
}

#[test]
fn equal_rows_make_equal_centroids() {
    let data = [1.5_f32, -2.0].repeat(50);
    let c = train(&data, 2, &opts(5), &never).unwrap();
    assert_eq!(c, [1.5, -2.0].repeat(5));
}

#[test]
fn one_list_is_the_mean_and_a_list_per_row_is_the_rows() {
    let data = [0.0_f32, 2.0, 4.0, 10.0];
    assert_eq!(train(&data, 1, &opts(1), &never).unwrap(), [4.0]);
    let mut c = train(&data, 1, &opts(4), &never).unwrap();
    c.sort_unstable_by(f32::total_cmp);
    assert_eq!(c, data);
}

#[test]
fn spherical_centroids_have_length_one() {
    let mut data = grouped(500, 6, 9, 11);
    data.as_chunks_mut::<6>()
        .0
        .iter_mut()
        .for_each(|r| assert!(normalize(r)));
    let o = KMeansOptions {
        spherical: true,
        ..opts(9)
    };
    for c in train(&data, 6, &o, &never).unwrap().as_chunks::<6>().0 {
        assert!((plain(c, &[0.0; 6]) - 1.0).abs() < 1e-6);
    }
    // Opposite rows cancel out: the centroid stays a row.
    let c = train(
        &[1.0, 0.0, -1.0, 0.0],
        2,
        &KMeansOptions { k: 1, ..o },
        &never,
    )
    .unwrap();
    assert_eq!(c[0].abs().to_bits(), 1.0_f32.to_bits());
}

#[test]
fn vectors_without_a_direction_are_not_scaled() {
    for v in [[0.0, 0.0], [f32::NAN, 1.0], [f32::INFINITY, 1.0]] {
        let mut w = v;
        assert!(!normalize(&mut w));
        assert_eq!(bits(&w), bits(&v));
    }
    // The square of these is past `f32`; a power of two keeps the ratio exact.
    let scale = 2.0_f32.powi(100);
    let mut v = [3.0 * scale, 4.0 * scale];
    assert!(normalize(&mut v));
    assert_eq!(v, [0.6, 0.8]);
}

#[test]
fn values_past_the_square_of_f32_still_train() {
    let data = [1e30_f32, -1e30, 2e30, -2e30];
    let c = train(&data, 1, &opts(2), &never).unwrap();
    assert!(c.iter().all(|x| x.is_finite()));
}

#[test]
fn wrong_input_is_refused() {
    let err = |data: &[f32], dim, k| train(data, dim, &opts(k), &never).unwrap_err();
    assert_eq!(
        err(&[1.0; 5], 2, 1),
        KMeansError::Shape { values: 5, dim: 2 }
    );
    assert_eq!(
        err(&[1.0; 5], 0, 1),
        KMeansError::Shape { values: 5, dim: 0 }
    );
    assert_eq!(err(&[1.0; 6], 2, 4), KMeansError::Lists { k: 4, rows: 3 });
    assert_eq!(err(&[1.0; 6], 2, 0), KMeansError::Lists { k: 0, rows: 3 });
    assert_eq!(err(&[], 2, 1), KMeansError::Lists { k: 1, rows: 0 });
    let data = [1.0, 2.0, 3.0, f32::NEG_INFINITY];
    assert_eq!(err(&data, 2, 1), KMeansError::NotFinite { row: 1 });
}

#[test]
fn a_stop_ends_every_step() {
    let data = grouped(3_000, 4, 10, 2);
    for threads in [1, 4] {
        let o = KMeansOptions {
            threads: NonZeroUsize::new(threads).unwrap(),
            ..opts(10)
        };
        let calls = AtomicUsize::new(0);
        let count = || {
            calls.fetch_add(1, Ordering::Relaxed);
            false
        };
        let whole = train(&data, 4, &o, &count).unwrap();
        let total = calls.into_inner();
        assert!(total > 20);
        for at in 0..total {
            let calls = AtomicUsize::new(0);
            let stop = || calls.fetch_add(1, Ordering::Relaxed) >= at;
            assert_eq!(
                train(&data, 4, &o, &stop),
                Err(KMeansError::Stopped),
                "{at}"
            );
        }
        assert_eq!(whole.len(), 40);
    }
}

#[test]
fn no_rounds_give_the_first_centroids() {
    let data = grouped(100, 3, 5, 4);
    let o = KMeansOptions {
        iterations: 0,
        ..opts(5)
    };
    let c = train(&data, 3, &o, &never).unwrap();
    assert_eq!(c.len(), 15);
    for c in c.as_chunks::<3>().0 {
        assert!(data.as_chunks::<3>().0.iter().any(|r| r == c));
    }
}

#[test]
fn the_memory_estimate_covers_the_buffers() {
    assert_eq!(
        train_bytes(64_000, 768, 1_000),
        1_000 * 768 * 12 + 64_000 * 12 + 32_000
    );
    assert_eq!(train_bytes(usize::MAX, 2, 2), usize::MAX);
}

#[test]
fn distances_past_f32_keep_their_order() {
    let mut out = [9_u32];
    assign(&[0.0], 1, &[3e20, 2e20], &mut out);
    assert_eq!(out, [1]);
    assign(&[0.0], 1, &[2e20, -2e20], &mut out);
    assert_eq!(out, [0]);
}

#[test]
fn filling_empty_lists_stops() {
    let mut lists = [0_u32, 0, 0];
    let mut dists = [1.0_f32, 2.0, 3.0];
    let out = fill_empty(&mut lists, &mut dists, 3, &|| true);
    assert!(matches!(out, Err(KMeansError::Stopped)), "{out:?}");
    assert_eq!(lists, [0, 0, 0]);
}
