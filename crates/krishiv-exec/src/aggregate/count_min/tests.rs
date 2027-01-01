// SPDX-License-Identifier: Apache-2.0
//! Tests of the count-min sketch accumulator.

use arrow_array::{Float64Array, Int32Array, LargeBinaryArray, LargeStringArray, StringArray};

use super::*;

fn acc_of(depth: u32, width: u32, seed: i32) -> CountMinAcc {
    CountMinAcc::new(depth, width, seed).expect("a shape within the budget")
}

impl CountMinAcc {
    /// The sketches of groups `ids`, the same as states and as results.
    fn rows(&self, ids: &[u32]) -> Result<Vec<Vec<u8>>> {
        let states = self.state(ids)?;
        let states: Vec<Vec<u8>> = states[0]
            .as_binary::<i32>()
            .iter()
            .map(|v| v.expect("a sketch").to_vec())
            .collect();
        let results = self.evaluate(ids)?;
        let results: Vec<Option<&[u8]>> = results.as_binary_view().iter().collect();
        let want: Vec<Option<&[u8]>> = states.iter().map(|v| Some(v.as_slice())).collect();
        assert_eq!(results, want);
        Ok(states)
    }
}

fn class(e: &krishiv_common::error::KrishivError) -> &'static str {
    e.error_class().name()
}

fn column(a: impl Array + 'static) -> ArrayRef {
    Arc::new(a)
}

/// The sketches of two groups after `arg`, whose rows go to the groups in turn.
fn sketches(arg: &ArrayRef) -> Vec<Vec<u8>> {
    let mut acc = acc_of(2, 8, 3);
    acc.resize(2);
    let groups: Vec<u32> = (0..arg.len()).map(|i| u32::from(i % 2 == 1)).collect();
    acc.update(&groups, arg, |_| true).expect("update");
    acc.rows(&[0, 1]).expect("rows")
}

#[test]
fn every_carrier_of_a_value_counts_alike() {
    let strings = ["a", "bb", "ccc"];
    let want = sketches(&column(StringArray::from_iter_values(strings)));
    assert_eq!(
        sketches(&column(LargeStringArray::from_iter_values(strings))),
        want
    );
    assert_eq!(
        sketches(&column(LargeBinaryArray::from_iter_values(strings))),
        want
    );
}

#[test]
fn partial_states_merge_into_the_sketch_of_all_rows() {
    let all = column(Int32Array::from(vec![Some(1), None, Some(2), Some(1)]));
    let mut whole = acc_of(2, 8, 3);
    whole.resize(1);
    whole.update(&[0; 4], &all, |_| true).expect("update");
    let mut merged = acc_of(2, 8, 3);
    merged.resize(1);
    for part in [all.slice(0, 2), all.slice(2, 2)] {
        let mut partial = acc_of(2, 8, 3);
        partial.resize(1);
        partial.update(&[0; 2], &part, |_| true).expect("update");
        let state = partial.state(&[0]).expect("state");
        let state = state[0].as_binary::<i32>();
        merged.merge(&[0], state).expect("merge");
    }
    assert_eq!(
        merged.rows(&[0]).expect("rows"),
        whole.rows(&[0]).expect("rows")
    );
    // A NULL state is skipped.
    merged
        .merge(&[0], &BinaryArray::from(vec![None::<&[u8]>]))
        .expect("null");
    assert_eq!(
        merged.rows(&[0]).expect("rows"),
        whole.rows(&[0]).expect("rows")
    );
}

#[test]
fn the_charge_covers_the_groups_it_adds() {
    let mut acc = acc_of(3, 100, 1);
    let projected = acc.projected(10);
    acc.reserve(10);
    acc.resize(10);
    assert!(projected >= 10 * 301 * 8);
    assert!(acc.size() >= 10 * 301 * 8 && acc.size() <= projected);
}

#[test]
fn foreign_input_is_an_error() {
    let mut acc = acc_of(1, 4, 1);
    acc.resize(1);
    let one = column(Int32Array::from(vec![1]));
    let float = column(Float64Array::from(vec![1.0]));
    let bad_state = BinaryArray::from_iter_values([b"x"]);
    let bad_state_twice = BinaryArray::from_iter_values([b"x"]);
    for e in [
        acc.update(&[0, 0], &one, |_| true).expect_err("length"),
        acc.update(&[5], &one, |_| true).expect_err("group"),
        acc.update(&[0], &float, |_| true).expect_err("type"),
        acc.merge(&[0], &bad_state).expect_err("shape"),
        acc.merge(&[0, 0], &bad_state_twice).expect_err("length"),
        acc.rows(&[3]).expect_err("group"),
    ] {
        assert_eq!(class(&e), "INTERNAL_ERROR", "{e}");
    }
    // Rows of no counters (an infinite eps) refuse the first value.
    let mut empty = acc_of(1, 0, 1);
    empty.resize(1);
    let e = empty.update(&[0], &one, |_| true).expect_err("empty rows");
    assert_eq!(class(&e), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    // A masked-out row is never counted: the sketch stays the empty one.
    empty.update(&[0], &one, |_| false).expect("masked");
    let oracle = acc_of(1, 0, 1);
    let mut oracle = oracle;
    oracle.resize(1);
    assert_eq!(
        empty.rows(&[0]).expect("rows"),
        oracle.rows(&[0]).expect("rows")
    );
}

#[test]
fn a_depth_past_the_coefficient_budget_is_unsupported_not_allocated() {
    let e = CountMinAcc::new(50_000_000, 4, 1).expect_err("too deep");
    assert_eq!(class(&e), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
}

#[test]
fn the_charge_covers_a_growth_of_both_vectors() {
    let mut acc = acc_of(2, 16, 1);
    acc.reserve(3);
    acc.resize(3);
    // Spare capacity is small: the next reserve grows both vectors.
    let projected = acc.projected(50);
    acc.reserve(50);
    acc.resize(53);
    assert!(acc.size() >= 53 * 32 * 8);
    assert!(acc.size() <= projected, "{} > {projected}", acc.size());
}

#[test]
fn a_count_min_only_batch_of_states_splits_by_bytes() {
    use crate::aggregate::accumulator::{Accumulator, STATE_BATCH_BYTES, state_prefix};
    use crate::aggregate::{AggregateExpr, AggregateFunction};
    use arrow_schema::DataType;
    let expr = AggregateExpr::new(
        AggregateFunction::CountMinSketch {
            depth: 2,
            width: 1_000_000,
            seed: 1,
        },
        0,
        DataType::Int32,
        "cm",
    );
    let acc = Accumulator::new(&expr, false).expect("accumulator");
    let ids: Vec<u32> = (0..10).collect();
    let n = state_prefix(&[acc], &ids, &mut 0, STATE_BATCH_BYTES);
    // About 16 MB a group: four fit under 64 MiB.
    assert_eq!(n, 4);
}

#[test]
fn a_group_that_exists_allocates_no_counters_until_it_is_reserved_and_used() {
    let mut acc = acc_of(4, 1000, 1);
    acc.resize(1);
    // The global aggregate's one group, before any input: no counters are held, but they are charged, since its
    // output builds them.
    assert_eq!(acc.counters.capacity(), 0);
    assert!(acc.size() >= 4 * 1000 * 8, "{}", acc.size());
    // The charge a batch asks for covers the counters it is about to fill.
    let projected = acc.projected(0);
    assert!(projected >= 4 * 1000 * 8, "{projected}");
    acc.reserve(0);
    let arg = column(arrow_array::Int64Array::from(vec![1_i64, 2, 3]));
    acc.update(&[0, 0, 0], &arg, |_| true).expect("update");
    assert!(acc.size() >= 4 * 1000 * 8 && acc.size() <= projected);
    // An untouched group still serializes as the empty sketch.
    let mut fresh = acc_of(4, 1000, 1);
    fresh.resize(1);
    let empty = acc_of(4, 1000, 1);
    let mut oracle = empty;
    oracle.resize(1);
    oracle.counters.resize(4 * 1000, 0);
    assert_eq!(
        fresh.rows(&[0]).expect("rows"),
        oracle.rows(&[0]).expect("rows")
    );
}

#[test]
fn the_charge_keeps_the_capacity_a_batch_without_new_groups_already_has() {
    let mut acc = acc_of(2, 16, 1);
    acc.reserve(3);
    acc.resize(3);
    let arg = column(arrow_array::Int64Array::from(vec![1_i64, 2, 3]));
    acc.update(&[0, 1, 2], &arg, |_| true).expect("update");
    let size = acc.size();
    assert_eq!(acc.projected(0), size);
}

/// (total, sum of counters, depth) read straight from a version 1 serialized sketch (Spark's layout: version, total,
/// depth, width, then the depth coefficients and the counters, all big-endian), so no expectation comes from `update`.
fn decoded(bytes: &[u8]) -> (i64, i64, usize) {
    let be8 = |at: usize| i64::from_be_bytes(bytes[at..at + 8].try_into().expect("eight bytes"));
    let depth = u32::from_be_bytes(bytes[12..16].try_into().expect("four bytes")) as usize;
    let counters = bytes[20 + depth * 8..].chunks(8).map(be8_of).sum();
    (be8(4), counters, depth)
}

fn be8_of(chunk: &[u8]) -> i64 {
    i64::from_be_bytes(chunk.try_into().expect("eight bytes"))
}

#[test]
fn counted_rows_reach_the_sketch_as_its_total_and_one_counter_a_row() {
    // Three non-NULL values; each adds 1 to one counter of each of the 2 rows, so the counters sum to 3 * 2.
    let all = column(Int32Array::from(vec![Some(1), None, Some(2), Some(1)]));
    let mut acc = acc_of(2, 8, 3);
    acc.resize(1);
    acc.update(&[0; 4], &all, |_| true).expect("update");
    let rows = acc.rows(&[0]).expect("rows");
    assert_eq!(decoded(&rows[0]), (3, 6, 2));
    // Strings, handed out to two groups in turn: "a" and "ccc" to group 0, "bb" to group 1.
    let strings = column(StringArray::from_iter_values(["a", "bb", "ccc"]));
    let by_group = sketches(&strings);
    assert_eq!(decoded(&by_group[0]), (2, 4, 2));
    assert_eq!(decoded(&by_group[1]), (1, 2, 2));
}

#[test]
fn results_past_one_block_keep_their_order() {
    // About 1.6 MB a sketch: one a block.
    let mut acc = acc_of(1, 200_000, 1);
    acc.resize(3);
    let arg = column(Int32Array::from(vec![1, 2, 3]));
    acc.update(&[0, 2, 2], &arg, |_| true).expect("update");
    let rows = acc.rows(&[2, 1, 0]).expect("rows");
    let totals: Vec<i64> = rows.iter().map(|r| decoded(r).0).collect();
    assert_eq!(totals, [2, 0, 1]);
    // Small ones share a block.
    let mut small = acc_of(1, 8, 1);
    small.resize(100);
    let ids: Vec<u32> = (0..100).collect();
    let out = small.evaluate(&ids).expect("results");
    assert_eq!(out.as_binary_view().data_buffers().len(), 1);
    assert_eq!(acc.rows(&[]).expect("no rows").len(), 0);
}

/// The process's peak resident size after a reset to its current size, and a reader of it, under nextest's process
/// per test on Linux, where it is this test's own; `None` elsewhere.
#[expect(
    clippy::disallowed_methods,
    reason = "a test reads the kernel's counters of its own process; no worker waits"
)]
fn peak_from_now() -> Option<(usize, impl Fn() -> Option<usize>)> {
    if !cfg!(target_os = "linux") || std::env::var_os("NEXTEST_EXECUTION_MODE").is_none() {
        return None;
    }
    let peak = || -> Option<usize> {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let line = status.lines().find(|l| l.starts_with("VmHWM:"))?;
        let kib: usize = line.split_whitespace().nth(1)?.parse().ok()?;
        Some(kib << 10)
    };
    std::fs::write("/proc/self/clear_refs", "5").ok()?;
    Some((peak()?, peak))
}

/// Asserts that `work` raises the process's peak by at most `limit` bytes and an eighth, and returns its result.
fn within<T>(limit: usize, what: &str, work: impl FnOnce() -> T) -> T {
    let Some((before, peak)) = peak_from_now() else {
        return work();
    };
    let out = work();
    let grown = peak().expect("a peak").saturating_sub(before);
    assert!(grown <= limit + limit / 8, "{what}: {grown} of {limit}");
    out
}

/// One sketch of 64 MB of counters, as a global aggregate's one group.
fn large() -> CountMinAcc {
    let mut acc = acc_of(1, 8_000_000, 1);
    acc.resize(1);
    acc
}

#[test]
fn the_output_of_an_empty_group_stays_within_its_charge() {
    let acc = large();
    let charge = acc.size();
    drop(within(charge, "result", || {
        acc.evaluate(&[0]).expect("result")
    }));
    drop(within(charge, "state", || acc.state(&[0]).expect("state")));
}

#[test]
fn an_empty_state_merges_without_counters() {
    let partial = large().state(&[0]).expect("state");
    let partial = partial[0].as_binary::<i32>();
    let mut acc = large();
    // The final phase as a whole takes one matrix: the output's.
    let one = acc.size();
    let result = within(one, "merge and result", || {
        acc.merge(&[0], partial).expect("merge");
        acc.evaluate(&[0]).expect("result")
    });
    assert_eq!(acc.counters.capacity(), 0);
    assert_eq!(result.as_binary_view().value(0), partial.value(0));
    // It is still checked: an empty sketch of another shape, or for a group that does not exist, is an error.
    let mut other = acc_of(1, 4, 1);
    other.resize(1);
    let foreign = other.state(&[0]).expect("state");
    for e in [
        acc.merge(&[0], foreign[0].as_binary::<i32>())
            .expect_err("shape"),
        acc.merge(&[1], partial).expect_err("group"),
    ] {
        assert_eq!(class(&e), "INTERNAL_ERROR", "{e}");
    }
}

#[test]
fn a_counted_group_and_its_output_stay_within_the_charge() {
    let arg = column(Int32Array::from(vec![1, 2]));
    let matrix = large().projected(0);
    assert_eq!(large().output_bound(0), 0);
    let charge = 2 * matrix + 1024;
    // Raw values, then the partial state they give.
    let state = within(charge, "update and state", || {
        let mut acc = large();
        acc.reserve(0);
        acc.update(&[0, 0], &arg, |_| true).expect("update");
        assert!(acc.size() <= matrix);
        let all = acc.size() + acc.output_bound(0);
        assert!(all >= 2 * 8_000_000 * 8 && all <= charge, "{all}");
        acc.state(&[0]).expect("state")
    });
    // That state merged, then the result.
    let state = state[0].as_binary::<i32>();
    let result = within(charge, "merge and result", || {
        let mut acc = large();
        acc.reserve(0);
        acc.merge(&[0], state).expect("merge");
        assert!(acc.size() + acc.output_bound(0) <= charge);
        acc.evaluate(&[0]).expect("result")
    });
    assert_eq!(result.as_binary_view().value(0), state.value(0));
}
