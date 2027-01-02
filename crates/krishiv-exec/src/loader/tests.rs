// SPDX-License-Identifier: Apache-2.0
//! Tests of the loader's order, defaults, bounds and state.

use krishiv_common::error::{ErrorClass, KrishivError};
use proptest::prelude::*;

use super::rng::{Domain, Rng};
use super::*;

fn settings(global_batch: u64, lanes: u32, window_units: u32) -> OrderSettings {
    OrderSettings {
        global_batch,
        lanes,
        window_units,
        seed: 42,
        shuffle: true,
        epoch_end: EpochEnd::Drop,
    }
}

/// The rows `lane` gives to `step`, as (unit, row in the unit).
fn lane_rows(order: &EpochOrder, unit_rows: &[u64], lane: u32, step: u64) -> Vec<(u32, u64)> {
    let mut out = Vec::new();
    for slice in order.lane_step(lane, step) {
        let window = &order.windows(lane)[slice.window];
        let rows: Vec<(u32, u64)> = window
            .units
            .iter()
            .flat_map(|u| (0..unit_rows[*u as usize]).map(|r| (*u, r)))
            .collect();
        assert_eq!(rows.len(), window.rows as usize);
        let places = order.row_order(lane, slice.window).unwrap();
        out.extend(slice.places.map(|p| {
            let row = places.as_ref().map_or(p, |o| o[p as usize]);
            rows[row as usize]
        }));
    }
    out
}

fn step_rows(order: &EpochOrder, unit_rows: &[u64], lanes: u32, step: u64) -> Vec<(u32, u64)> {
    (0..lanes)
        .flat_map(|l| lane_rows(order, unit_rows, l, step))
        .collect()
}

fn class(error: &KrishivError) -> ErrorClass {
    error.error_class()
}

/// Order version 1. The values come from a second implementation, written in
/// Python from the rule's text; they never change. A new rule is a new
/// version with its own recorded order.
#[test]
fn order_version_1_is_recorded() {
    let mut rng = Rng::keyed(Domain::Units, &[7, 3]);
    assert_eq!(
        [rng.next_u64(), rng.next_u64(), rng.next_u64()],
        [
            0x8c90_2afd_6ded_e4bd,
            0x532c_5179_4c17_99f7,
            0x02e9_18f5_8914_1e5f,
        ]
    );
    assert_eq!(
        Rng::keyed(Domain::Rows, &[7, 3]).permutation(10),
        [5, 7, 0, 2, 8, 9, 1, 3, 4, 6]
    );
    let units = [5, 0, 7, 3, 6, 4, 8, 2];
    let order = EpochOrder::new(&units, &settings(8, 2, 2), 1).unwrap();
    let steps: Vec<_> = (0..order.steps())
        .map(|s| step_rows(&order, &units, 2, s))
        .collect();
    assert_eq!(
        steps,
        [
            [
                (7, 0),
                (4, 0),
                (4, 1),
                (4, 3),
                (5, 3),
                (6, 1),
                (6, 3),
                (5, 0)
            ],
            [
                (4, 4),
                (4, 5),
                (4, 2),
                (7, 1),
                (5, 1),
                (6, 7),
                (6, 2),
                (6, 6)
            ],
            [
                (0, 1),
                (0, 4),
                (3, 1),
                (0, 2),
                (6, 4),
                (5, 2),
                (6, 5),
                (6, 0)
            ],
            [
                (0, 0),
                (0, 3),
                (3, 2),
                (3, 0),
                (2, 5),
                (2, 2),
                (2, 1),
                (2, 4)
            ],
        ]
    );
    assert_eq!(order.dropped_rows(), 3);
}

#[test]
fn without_shuffle_one_lane_gives_table_order() {
    let units = [3, 0, 4, 5];
    let plain = OrderSettings {
        shuffle: false,
        ..settings(4, 1, 1)
    };
    let order = EpochOrder::new(&units, &plain, 9).unwrap();
    let rows: Vec<_> = (0..order.steps())
        .flat_map(|s| step_rows(&order, &units, 1, s))
        .collect();
    let table: Vec<_> = [0_u32, 2, 3]
        .iter()
        .flat_map(|u| (0..units[*u as usize]).map(|r| (*u, r)))
        .collect();
    assert_eq!(rows, table);
}

#[test]
fn epochs_and_seeds_differ() {
    let units = vec![50; 20];
    let of = |seed, epoch| {
        let s = OrderSettings {
            seed,
            ..settings(20, 2, 3)
        };
        step_rows(&EpochOrder::new(&units, &s, epoch).unwrap(), &units, 2, 0)
    };
    assert_eq!(of(1, 0), of(1, 0));
    assert_ne!(of(1, 0), of(1, 1));
    assert_ne!(of(1, 0), of(2, 0));
}

/// A filter that keeps 1 row in 1,000 leaves units far smaller than a lane's
/// share; the window then grows by rows.
#[test]
fn a_selective_filter_needs_no_third_window() {
    let units: Vec<u64> = (0..2000).map(|i| 5 + i % 7).collect();
    let order = EpochOrder::new(&units, &settings(1024, 8, 1), 0).unwrap();
    assert!(order.steps() > 0);
    for lane in 0..8 {
        assert!(order.windows(lane).iter().all(|w| w.rows >= 128));
        for step in 0..order.steps() {
            assert!(order.lane_step(lane, step).len() <= 2);
        }
    }
}

#[test]
fn padding_repeats_the_lanes_own_start() {
    let units = [10, 3];
    let pad = OrderSettings {
        epoch_end: EpochEnd::Pad,
        ..settings(4, 2, 1)
    };
    let order = EpochOrder::new(&units, &pad, 0).unwrap();
    assert_eq!(order.steps(), 5);
    assert_eq!((order.dropped_rows(), order.repeated_rows()), (0, 7));
    let short = u32::from(order.windows(1)[0].units == [1]);
    let rows: Vec<_> = (0..5)
        .flat_map(|s| lane_rows(&order, &units, short, s))
        .collect();
    assert_eq!(rows.len(), 10);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(*row, rows[i % 3]);
    }
}

#[test]
fn settings_without_an_order_are_refused() {
    let units = [5, 5, 0];
    for (bad, expected) in [
        (
            settings(0, 1, 1),
            ErrorClass::KrishivMlLoaderInvalidArgument,
        ),
        (
            settings(4, 0, 1),
            ErrorClass::KrishivMlLoaderInvalidArgument,
        ),
        (
            settings(4, 1, 0),
            ErrorClass::KrishivMlLoaderInvalidArgument,
        ),
        (
            settings(4, 3, 1),
            ErrorClass::KrishivMlLoaderInvalidArgument,
        ),
        (settings(4, 4, 1), ErrorClass::KrishivMlLoaderTooFewUnits),
    ] {
        let error = EpochOrder::new(&units, &bad, 0).unwrap_err();
        assert_eq!(class(&error), expected, "{bad:?}");
    }
    let huge = [u64::from(u32::MAX), 1];
    let error = EpochOrder::new(&huge, &settings(1, 1, 2), 0).unwrap_err();
    assert_eq!(class(&error), ErrorClass::KrishivMlLoaderInvalidArgument);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Every row at most once per epoch, exactly the counted rows left out,
    /// and never more than two windows for a lane's share.
    #[test]
    fn an_epoch_gives_every_row_once(
        units in prop::collection::vec(0_u64..40, 8..60),
        lanes in prop::sample::select(vec![1_u32, 2, 4, 8]),
        share in 1_u64..30,
        window_units in 1_u32..6,
        seed: u64,
        epoch in 0_u64..5,
        shuffle: bool,
    ) {
        prop_assume!(units.iter().filter(|r| **r > 0).count() >= lanes as usize);
        let s = OrderSettings { seed, shuffle, ..settings(share * u64::from(lanes), lanes, window_units) };
        let order = EpochOrder::new(&units, &s, epoch).unwrap();
        let mut seen = std::collections::HashSet::new();
        for step in 0..order.steps() {
            for lane in 0..lanes {
                prop_assert!(order.lane_step(lane, step).len() <= 2);
            }
            for row in step_rows(&order, &units, lanes, step) {
                prop_assert!(seen.insert(row));
            }
        }
        let total: u64 = units.iter().sum();
        prop_assert_eq!(seen.len() as u64 + order.dropped_rows(), total);
        prop_assert!(order.lane_step(0, order.steps()).is_empty());

        // Padded, every row comes at least once.
        let pad = OrderSettings { epoch_end: EpochEnd::Pad, ..s };
        let order = EpochOrder::new(&units, &pad, epoch).unwrap();
        let mut given = 0;
        let mut seen = std::collections::HashSet::new();
        for step in 0..order.steps() {
            let rows = step_rows(&order, &units, lanes, step);
            prop_assert_eq!(rows.len() as u64, s.global_batch);
            given += rows.len() as u64;
            seen.extend(rows);
        }
        prop_assert_eq!(seen.len() as u64, total);
        prop_assert_eq!(given - total, order.repeated_rows());
    }

    /// The bound holds for units that take memory besides their rows: for the
    /// windows, and for a batch at the mean row of its windows.
    #[test]
    fn units_with_a_part_of_their_own_stay_within_the_bound(
        sizes in prop::collection::vec((1_u64..60, 0_u64..20_000), 4..50),
        share in 1_u64..100,
        window_units in 1_u32..6,
        epoch in 0_u64..4,
        pad: bool,
    ) {
        let epoch_end = if pad { EpochEnd::Pad } else { EpochEnd::Drop };
        let s = OrderSettings { epoch_end, shuffle: false, ..settings(share * 2, 2, window_units) };
        let units: Vec<UnitSize> = sizes.iter()
            .map(|(rows, own)| UnitSize { rows: *rows, bytes: rows * 8 + own, decoded_bytes: 0 })
            .collect();
        let rows: Vec<u64> = units.iter().map(|u| u.rows).collect();
        let rank = RankShape { ranks: 1, decode_threads: 1, prefetch_batches: 0 };
        let bound = MemoryBound::new(&units, &s, &rank).unwrap();
        let order = EpochOrder::new(&rows, &s, epoch).unwrap();
        let bytes = |lane: u32, window: usize| -> u64 {
            order.windows(lane)[window].units.iter().map(|u| units[*u as usize].bytes).sum()
        };
        for lane in 0..2 {
            for window in 0..order.windows(lane).len() {
                prop_assert!(bytes(lane, window) * 4 <= bound.windows);
            }
        }
        for step in 0..order.steps() {
            let mut batch = 0;
            for lane in 0..2 {
                for slice in order.lane_step(lane, step) {
                    let rows = u64::from(order.windows(lane)[slice.window].rows);
                    batch += bytes(lane, slice.window) * slice.places.len() as u64 / rows;
                }
            }
            prop_assert!(batch <= bound.prefetch, "{} {}", batch, bound.prefetch);
        }
    }

    /// The bound holds for the windows an epoch really builds.
    #[test]
    fn no_window_is_larger_than_the_bound(
        rows in prop::collection::vec(1_u64..60, 4..50),
        share in 1_u64..100,
        window_units in 1_u32..6,
        epoch in 0_u64..4,
    ) {
        let s = settings(share * 2, 2, window_units);
        let units: Vec<UnitSize> = rows.iter()
            .map(|r| UnitSize { rows: *r, bytes: r * 8, decoded_bytes: r * 8 })
            .collect();
        let rank = RankShape { ranks: 1, decode_threads: 1, prefetch_batches: 0 };
        let bound = MemoryBound::new(&units, &s, &rank).unwrap();
        let order = EpochOrder::new(&rows, &s, epoch).unwrap();
        for lane in 0..2 {
            for w in order.windows(lane) {
                // 8 bytes of a row and 4 of its place in the order, 2 lanes twice.
                prop_assert!(u64::from(w.rows) * (8 + 4) * 4 <= bound.windows);
            }
        }
    }
}

#[test]
fn bounded_draws_are_even() {
    let mut rng = Rng::keyed(Domain::Units, &[1]);
    let mut counts = [0_u32; 6];
    for _ in 0..60_000 {
        counts[rng.below(6) as usize] += 1;
    }
    assert!(
        counts.iter().all(|c| (9_500..10_500).contains(c)),
        "{counts:?}"
    );
    assert_eq!(rng.below(0), 0);
    assert_eq!(Rng::keyed(Domain::Rows, &[1]).permutation(0), [0_u32; 0]);
}

#[test]
fn spread_matches_the_design_note() {
    for (units, batch, lanes, window, spread) in [
        (94, 64, 8, 8, 1.33),
        (94, 1024, 8, 8, 3.66),
        (94, 1024, 16, 64, 1.70),
        (94, 1024, 1, 32, 4.77),
        (1000, 1024, 16, 8, 2.87),
    ] {
        let got = expected_spread(units, batch, lanes, window);
        assert!(
            (got - spread).abs() < 0.006,
            "{units} {batch} {lanes} {window}: {got}"
        );
    }
}

#[test]
fn default_windows_match_the_design_note() {
    for (units, batch, windows) in [
        (94, 64, [47, 6, 3]),
        (94, 256, [94, 11, 5]),
        (94, 1024, [94, 11, 5]),
        (1000, 64, [50, 7, 4]),
        (1000, 256, [200, 25, 13]),
        (1000, 1024, [500, 63, 31]),
        (10_000, 64, [52, 7, 4]),
        (10_000, 256, [205, 26, 13]),
        (10_000, 1024, [770, 97, 49]),
    ] {
        let got = [1, 8, 16].map(|c| default_window_units(units, batch, c, None).window_units);
        assert_eq!(got, windows, "{units} units, batch {batch}");
    }
    let choice = default_window_units(94, 1024, 16, None);
    assert!((choice.spread - 1.70).abs() < 0.006);
    let capped = default_window_units(1000, 1024, 8, Some((10, WindowCap::Memory)));
    assert_eq!(capped.window_units, 10);
    assert_eq!(capped.capped, Some((63, WindowCap::Memory)));
    let free = default_window_units(1000, 1024, 8, Some((100, WindowCap::Memory)));
    assert_eq!((free.window_units, free.capped), (63, None));
}

#[test]
fn default_lanes_match_the_adr() {
    let lanes =
        |units: usize, ranks| default_lanes(&vec![7_808; units], 1024, ranks, 0, true).unwrap();
    let one = lanes(94, 1);
    assert_eq!((one.lanes, one.loses_too_much()), (2, false));
    let eight = lanes(94, 8);
    assert_eq!((eight.lanes, eight.loses_too_much()), (8, true));
    assert!((eight.row_loss - 0.064).abs() < 0.001, "{eight:?}");
    let many = lanes(1000, 1);
    assert_eq!((many.lanes, many.loses_too_much()), (8, false));

    let error = default_lanes(&[10; 50], 1024, 12, 0, true).unwrap_err();
    assert_eq!(class(&error), ErrorClass::KrishivMlLoaderBatchNotDivisible);
    assert!(error.to_string().contains("1020 or 1032"), "{error}");
    let error = default_lanes(&[10, 0, 10], 1024, 4, 0, true).unwrap_err();
    assert_eq!(class(&error), ErrorClass::KrishivMlLoaderTooFewUnits);
}

fn even_units(n: usize) -> Vec<UnitSize> {
    vec![
        UnitSize {
            rows: 100,
            bytes: 1_000,
            decoded_bytes: 4_000,
        };
        n
    ]
}

#[test]
fn memory_bound_counts_its_parts() {
    let rank = RankShape {
        ranks: 2,
        decode_threads: 3,
        prefetch_batches: 2,
    };
    // Share: 80 rows / 8 lanes = 10 rows = 100 bytes; window: 2 units + share
    // = 2,100 bytes and 210 rows, so 840 bytes of row order.
    let bound = MemoryBound::new(&even_units(40), &settings(80, 8, 2), &rank).unwrap();
    assert_eq!(bound.windows, 4 * 2 * (2_100 + 840));
    assert_eq!(bound.decode, 12_000);
    assert_eq!(bound.prefetch, 3 * 40 * 10);
    assert_eq!(bound.places, 40 * 16);
    assert_eq!(bound.first_batch, 4 * 8_100);
    assert_eq!(bound.total(), 23_520 + 12_000 + 1_200 + 640);
    let mut in_order = settings(80, 8, 2);
    in_order.shuffle = false;
    let bound = MemoryBound::new(&even_units(40), &in_order, &rank).unwrap();
    assert_eq!(bound.windows, 4 * 2 * 2_100);
}

/// A group of 10 rows takes what its arrays are allocated for, which is no
/// reason to take every row of a batch for that wide.
#[test]
fn a_tiny_unit_does_not_make_every_row_wide() {
    let large = UnitSize {
        rows: 100_000,
        bytes: 800_000,
        decoded_bytes: 800_000,
    };
    let tiny = UnitSize {
        rows: 10,
        bytes: 8_096,
        decoded_bytes: 8_096,
    };
    let rank = RankShape {
        ranks: 1,
        decode_threads: 1,
        prefetch_batches: 0,
    };
    let mut units = vec![large; 20];
    let even = MemoryBound::new(&units, &settings(40_000, 4, 2), &rank).unwrap();
    units.push(tiny);
    for epoch_end in [EpochEnd::Drop, EpochEnd::Pad] {
        let s = OrderSettings {
            epoch_end,
            ..settings(40_000, 4, 2)
        };
        let bound = MemoryBound::new(&units, &s, &rank).unwrap();
        assert!(bound.prefetch >= even.prefetch);
        // 4 lanes, and 3 units at most in a window: 16 KiB for each.
        assert!(
            bound.prefetch <= even.prefetch + 4 * 3 * 16_384,
            "{bound:?}"
        );
        assert!(bound.windows <= even.windows * 11 / 10, "{bound:?}");
    }

    // Units that are all tiny: a batch has the rows of four, a lane.
    let s = settings(160, 4, 1);
    let bound = MemoryBound::new(&[tiny; 40], &s, &rank).unwrap();
    assert!(bound.prefetch >= 16 * 8_096, "{bound:?}");

    // One lane with fewer rows than a batch gives the same rows again.
    let s = OrderSettings {
        epoch_end: EpochEnd::Pad,
        ..settings(1_000, 1, 1)
    };
    let bound = MemoryBound::new(&[tiny], &s, &rank).unwrap();
    assert!(bound.prefetch >= 100 * 8_096, "{bound:?}");
}

#[test]
fn the_first_batch_bound_counts_the_units_a_window_needs_for_its_rows() {
    let one_row = UnitSize {
        rows: 1,
        bytes: 8,
        decoded_bytes: 1 << 20,
    };
    let rank = RankShape {
        ranks: 1,
        decode_threads: 1,
        prefetch_batches: 1,
    };
    // One lane of 1,024 rows: the first window holds all 1,024 units.
    let units = vec![one_row; 1_024];
    let bound = MemoryBound::new(&units, &settings(1_024, 1, 1), &rank).unwrap();
    assert_eq!(bound.first_batch, 1_024 << 20);
}

#[test]
fn a_limit_takes_threads_first_and_never_the_window() {
    let units = even_units(40);
    let s = settings(80, 8, 2);
    let rank = RankShape {
        ranks: 2,
        decode_threads: 3,
        prefetch_batches: 2,
    };
    let fit = |limit| MemoryBound::fit(&units, &s, &rank, limit).map(|(t, b)| (t, b.total()));
    assert_eq!(fit(37_360).unwrap(), (3, 37_360));
    assert_eq!(fit(37_359).unwrap(), (2, 33_360));
    assert_eq!(fit(29_360).unwrap(), (1, 29_360));
    let error = fit(29_359).unwrap_err();
    assert_eq!(class(&error), ErrorClass::KrishivMlLoaderMemory);
    assert!(error.to_string().contains("window_units=1"), "{error}");
    let error = fit(100).unwrap_err();
    assert!(
        error.to_string().contains("no window_units fits"),
        "{error}"
    );

    // A quarter of the limit holds two windows of 3 units in each of 4 lanes.
    let cap = MemoryBound::window_cap(&units, &s, &rank, 4 * 4 * 2 * 4_340).unwrap();
    assert_eq!(cap, (3, WindowCap::Memory));
}

#[test]
fn ranks_must_divide_the_lanes() {
    let rank = RankShape {
        ranks: 3,
        decode_threads: 1,
        prefetch_batches: 0,
    };
    let error = MemoryBound::new(&even_units(40), &settings(80, 8, 2), &rank).unwrap_err();
    assert_eq!(
        class(&error),
        ErrorClass::KrishivMlLoaderRanksNotDividingLanes
    );
    assert!(error.to_string().contains("1, 2, 4, 8"), "{error}");
}

#[test]
fn a_loaded_state_resumes_through_set_epoch() {
    let mut at = LoaderPosition::new("abc".to_owned());
    at.set_epoch(3);
    assert_eq!(at.begin(10).unwrap(), 0);
    for _ in 0..4 {
        at.advance();
    }
    let saved = LoaderState::from_json(&at.state().to_json()).unwrap();
    assert_eq!((saved.epoch, saved.step), (3, 4));

    let mut next = LoaderPosition::new("abc".to_owned());
    next.load(&saved).unwrap();
    assert_eq!(next.state(), saved);
    next.set_epoch(3);
    assert_eq!(next.begin(10).unwrap(), 4);
    // The same epoch again, with nothing loaded, starts over.
    next.set_epoch(3);
    assert_eq!(next.begin(10).unwrap(), 0);

    next.load(&saved).unwrap();
    next.set_epoch(4);
    assert_eq!(next.begin(10).unwrap(), 0);

    // Saved after the last step: no batch is left, then a full epoch.
    let end = LoaderState {
        step: 10,
        ..saved.clone()
    };
    next.load(&end).unwrap();
    assert_eq!(next.begin(10).unwrap(), 10);
    assert_eq!(next.begin(10).unwrap(), 0);

    next.load(&LoaderState { step: 11, ..saved }).unwrap();
    let error = next.begin(10).unwrap_err();
    assert_eq!(class(&error), ErrorClass::KrishivMlLoaderInvalidState);
}

#[test]
fn foreign_states_are_refused() {
    let mut at = LoaderPosition::new("abc".to_owned());
    let other = LoaderPosition::new("xyz".to_owned()).state();
    let error = at.load(&other).unwrap_err();
    assert_eq!(class(&error), ErrorClass::KrishivMlLoaderOtherPlan);
    for bad in [
        serde_json::json!({}),
        serde_json::json!({"version": 2, "plan_hash": "abc", "epoch": 0, "step": 0}),
        serde_json::json!({"version": 1, "plan_hash": 5, "epoch": 0, "step": 0}),
        serde_json::json!({"version": 1, "plan_hash": "abc", "epoch": -1, "step": 0}),
        serde_json::json!({"version": 1, "plan_hash": "abc", "epoch": 0}),
    ] {
        let error = LoaderState::from_json(&bad).unwrap_err();
        assert_eq!(
            class(&error),
            ErrorClass::KrishivMlLoaderInvalidState,
            "{bad}"
        );
    }
}
