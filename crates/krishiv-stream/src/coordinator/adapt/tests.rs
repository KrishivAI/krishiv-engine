// SPDX-License-Identifier: Apache-2.0
//! Policy table tests: grow, cap, hysteresis, the checkpoint time rule and the ceiling's bounds.

use std::collections::BTreeMap;
use std::time::Duration;

use super::*;

const fn ms(v: u64) -> Duration {
    Duration::from_millis(v)
}

fn cost(per_epoch: u64, backpressured: u64) -> EpochCost {
    EpochCost {
        per_epoch: ms(per_epoch),
        backpressured: ms(backpressured),
    }
}

#[test]
fn the_epoch_doubles_only_when_per_epoch_work_dominates_and_a_task_is_backpressured() {
    // (per-epoch work of the bottleneck, backpressured, next interval) from a 100 ms epoch.
    let table = [
        (60, 5, 200),  // over half and backpressured: grow
        (60, 0, 100),  // over half, nobody waits: the work does not hold anyone back
        (50, 5, 100),  // exactly half is not over it
        (20, 50, 100), // backpressure from per-row work (a slow sink): no growth
        (51, 1, 200),
    ];
    for (work, bp, next) in table {
        let mut s = EpochSizer::new(ms(100), ms(1000));
        assert_eq!(s.observe(&[cost(work, bp)]), ms(next), "{work} {bp}");
    }
}

#[test]
fn the_bottleneck_is_the_task_with_the_most_per_epoch_work() {
    let mut s = EpochSizer::new(ms(100), ms(1000));
    // A cheap task is backpressured, an expensive one is the bottleneck: grow.
    assert_eq!(s.observe(&[cost(5, 10), cost(70, 0)]), ms(200));
    // No acks: nothing to learn, and an empty epoch counts as calm.
    assert_eq!(s.observe(&[]), ms(200));
}

#[test]
fn growth_stops_at_the_ceiling() {
    let mut s = EpochSizer::new(ms(100), ms(300));
    let hot = [cost(1000, 1)];
    assert_eq!(s.observe(&hot), ms(200));
    assert_eq!(s.observe(&hot), ms(300));
    assert_eq!(s.observe(&hot), ms(300));
    // A ceiling below the base is the base: no growth.
    let mut fixed = EpochSizer::new(ms(100), ms(50));
    assert_eq!(fixed.observe(&hot), ms(100));
}

#[test]
fn the_epoch_halves_back_after_three_calm_epochs_in_a_row() {
    let mut s = EpochSizer::new(ms(100), ms(1000));
    let hot = [cost(1000, 1)];
    s.observe(&hot);
    s.observe(&hot);
    assert_eq!(s.interval(), ms(400));
    let calm = [cost(10, 0)]; // under a tenth of 400 ms
    assert_eq!(s.observe(&calm), ms(400));
    assert_eq!(s.observe(&calm), ms(400));
    // A middling epoch resets the count (hysteresis).
    assert_eq!(s.observe(&[cost(100, 0)]), ms(400));
    assert_eq!(s.observe(&calm), ms(400));
    assert_eq!(s.observe(&calm), ms(400));
    assert_eq!(s.observe(&calm), ms(200));
    for _ in 0..3 {
        s.observe(&calm);
    }
    assert_eq!(s.interval(), ms(100));
    // Never below the base.
    for _ in 0..6 {
        s.observe(&calm);
    }
    assert_eq!(s.interval(), ms(100));
}

#[test]
fn a_growth_restarts_the_calm_count() {
    let mut s = EpochSizer::new(ms(100), ms(1000));
    let calm = [cost(1, 0)];
    s.observe(&calm);
    s.observe(&calm);
    assert_eq!(s.observe(&[cost(1000, 1)]), ms(200));
    s.observe(&calm);
    s.observe(&calm);
    assert_eq!(s.interval(), ms(200));
    assert_eq!(s.observe(&calm), ms(100));
}

#[test]
fn a_checkpoint_is_due_by_time_whatever_the_epochs_length() {
    let mut t = CheckpointTimer::new(ms(1000));
    // Barriers at growing intervals: 100, 300, 700, 1500, 3100 ms ...
    let kinds: Vec<bool> = [100, 300, 700, 1500, 3100, 3200, 4200]
        .map(|at| t.is_checkpoint(ms(at)))
        .to_vec();
    assert_eq!(kinds, [false, false, false, true, true, false, true]);
    // A replay of the same barrier times gives the same kinds.
    let mut again = CheckpointTimer::new(ms(1000));
    let replay: Vec<bool> = [100, 300, 700, 1500, 3100, 3200, 4200]
        .map(|at| again.is_checkpoint(ms(at)))
        .to_vec();
    assert_eq!(replay, kinds);
}

fn conf(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[test]
fn the_ceiling_is_at_most_the_checkpoint_interval_and_at_least_the_base() {
    let key = "krishiv.stream.maxEpochInterval";
    // Default 10 s, lowered to a shorter checkpoint interval, never below the base.
    assert_eq!(
        epoch_ceiling(&conf(&[]), ms(100), Duration::from_secs(60)).unwrap(),
        Duration::from_secs(10)
    );
    assert_eq!(
        epoch_ceiling(&conf(&[]), ms(100), Duration::from_secs(5)).unwrap(),
        Duration::from_secs(5)
    );
    assert_eq!(
        epoch_ceiling(&conf(&[]), Duration::from_secs(20), Duration::from_secs(60)).unwrap(),
        Duration::from_secs(20)
    );
    assert_eq!(
        epoch_ceiling(&conf(&[(key, "2s")]), ms(100), Duration::from_secs(5)).unwrap(),
        Duration::from_secs(2)
    );
    for (value, why) in [
        ("6s", "at most `krishiv.checkpointInterval`"),
        ("50ms", "at least `krishiv.stream.epochInterval`"),
    ] {
        let e = epoch_ceiling(&conf(&[(key, value)]), ms(100), Duration::from_secs(5))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("KRISHIV_INVALID_CONFIG_VALUE") && e.contains(why),
            "{e}"
        );
    }
    assert!(epoch_ceiling(&conf(&[(key, "soon")]), ms(100), ms(5000)).is_err());
}

/// A base above the checkpoint interval: unset, the ceiling is the base (the epoch never grows,
/// and every barrier is a checkpoint barrier); any set value is refused, as no value is both at
/// most the checkpoint interval and at least the base.
#[test]
fn a_base_above_the_checkpoint_interval_pins_the_ceiling_to_the_base() {
    let key = "krishiv.stream.maxEpochInterval";
    let (base, checkpoint) = (Duration::from_secs(20), Duration::from_secs(5));
    assert_eq!(epoch_ceiling(&conf(&[]), base, checkpoint).unwrap(), base);
    for value in ["5s", "20s", "30s"] {
        assert!(
            epoch_ceiling(&conf(&[(key, value)]), base, checkpoint).is_err(),
            "{value}"
        );
    }
}

#[test]
fn epoch_batched_runs_adapt_only_when_the_experimental_key_says_so() {
    let key = "krishiv.experimental.stream.adaptEpochs";
    assert!(!epoch_batched_adapts(&conf(&[])).unwrap());
    assert!(epoch_batched_adapts(&conf(&[(key, "true")])).unwrap());
    assert!(!epoch_batched_adapts(&conf(&[(key, "FALSE")])).unwrap());
    assert!(epoch_batched_adapts(&conf(&[(key, "maybe")])).is_err());
}

#[test]
fn an_epoch_cost_is_the_meter_delta_of_barrier_and_backpressured_time() {
    let before = TaskTimes {
        busy_ns: 900,
        barrier_ns: 1_000_000,
        backpressured_ns: 4_000_000,
        idle_ns: 7,
        ..TaskTimes::default()
    };
    let now = TaskTimes {
        busy_ns: 50_000_000,
        barrier_ns: 3_000_000,
        backpressured_ns: 9_000_000,
        idle_ns: 70_000_000,
        ..TaskTimes::default()
    };
    // Only the barrier part of busy time is per-epoch work; idle time counts nowhere.
    assert_eq!(EpochCost::between(&before, &now), cost(2, 5));
    assert_eq!(EpochCost::between(&now, &now), cost(0, 0));
}

#[test]
fn a_meter_that_went_back_counts_as_no_cost() {
    let before = TaskTimes {
        barrier_ns: 5_000_000,
        backpressured_ns: 5_000_000,
        ..TaskTimes::default()
    };
    let restarted = TaskTimes {
        barrier_ns: 1_000_000,
        ..TaskTimes::default()
    };
    assert_eq!(EpochCost::between(&before, &restarted), cost(0, 0));
}
