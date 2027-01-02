// SPDX-License-Identifier: Apache-2.0
//! The cut decisions (S2 R2, R3, R8, R9, R10): split assignment, first-seen splits and starts,
//! new data, the no-data rule (T10's pure part) and the continuous positions.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_types::stream::{
    EpochId, NoDataEpoch, SourceId, SourceOffset, SourceSplit, SplitId, TaskId,
};

use super::{
    Assignment, NoDataRule, OperatorNoData, SplitOffsets, barrier_positions, first_seen,
    has_new_data, read_starts,
};
use crate::ack::BarrierAck;
use crate::source::ReadUnit;

fn task(partition: u32) -> TaskId {
    TaskId {
        fragment: 0,
        partition,
    }
}

fn split(name: &str) -> SourceSplit {
    SourceSplit {
        source: SourceId(0),
        split: SplitId::new(name),
    }
}

fn off(n: u8) -> SourceOffset {
    SourceOffset {
        version: 1,
        bytes: Arc::from(vec![n]),
    }
}

fn offsets(pairs: &[(&str, u8)]) -> SplitOffsets {
    pairs.iter().map(|(s, n)| (split(s), off(*n))).collect()
}

fn unit(name: &str, index: u32) -> ReadUnit {
    ReadUnit {
        split: SplitId::new(name),
        index,
        version: 1,
        descriptor: Arc::from(Vec::new()),
    }
}

fn ack(partition: u32, positions: Vec<(SourceSplit, ReadUnit, SourceOffset)>) -> BarrierAck {
    BarrierAck {
        epoch: EpochId(4),
        generation: 1,
        task: task(partition),
        source_positions: positions,
        event_time: Vec::new(),
        watermarks: Vec::new(),
        split_watermarks: Vec::new(),
        state: Vec::new(),
        prepared: Vec::new(),
        ended_splits: Vec::new(),
        new_splits: Vec::new(),
        rows_in: 0,
        rows_out: 0,
        late_rows: Vec::new(),
        key_load: Vec::new(),
        future_rows: Vec::new(),
        bad_records: 0,
        source_gaps: Vec::new(),
    }
}

#[test]
fn a_new_split_goes_to_the_task_with_the_fewest_and_stays() {
    let mut a = Assignment::new([task(0), task(1)]);
    assert_eq!(a.assign(split("a")).ok(), Some(task(0)));
    assert_eq!(a.assign(split("b")).ok(), Some(task(1)));
    assert_eq!(a.assign(split("c")).ok(), Some(task(0)));
    // Held splits stay where they are.
    assert_eq!(a.assign(split("b")).ok(), Some(task(1)));
    assert_eq!(a.assign(split("d")).ok(), Some(task(1)));
    assert_eq!(a.owner(&split("c")), Some(task(0)));
    assert_eq!(
        a.splits_of(task(0)).cloned().collect::<Vec<_>>(),
        vec![split("a"), split("c")]
    );
    // An ended split frees its place; the task still is a source task.
    a.retire(&split("a"));
    assert_eq!(a.owner(&split("a")), None);
    assert_eq!(a.assign(split("e")).ok(), Some(task(0)));
    assert_eq!(a.tasks().collect::<Vec<_>>(), vec![task(0), task(1)]);
}

#[test]
fn a_split_goes_only_to_a_task_that_reads_its_source() {
    let of = |source, name: &str| SourceSplit {
        source: SourceId(source),
        ..split(name)
    };
    let mut a = Assignment::new([task(0), task(1), task(2)]).reading(BTreeMap::from([
        (task(0), SourceId(0)),
        (task(1), SourceId(1)),
        (task(2), SourceId(1)),
    ]));
    // Task 0 has the fewest splits from the second one on, and gets none of source 1.
    assert_eq!(a.assign(of(1, "a")).ok(), Some(task(1)));
    assert_eq!(a.assign(of(1, "b")).ok(), Some(task(2)));
    assert_eq!(a.assign(of(1, "c")).ok(), Some(task(1)));
    assert_eq!(a.assign(of(0, "a")).ok(), Some(task(0)));
    // The splits of an ended task stay with the tasks of the same source; without one it is an error.
    assert_eq!(a.remove_task(task(1)).len(), 2);
    assert_eq!(a.assign(of(1, "a")).ok(), Some(task(2)));
    assert_eq!(a.remove_task(task(0)).len(), 1);
    let err = (a.assign(of(0, "a")).err()).map_or(String::new(), |e| e.to_string());
    assert!(err.contains("no live source task"), "{err}");
}

#[test]
fn an_ended_task_gives_its_splits_back_and_no_task_is_an_error() {
    let mut a = Assignment::new([task(0)]);
    assert!(a.assign(split("a")).is_ok());
    assert_eq!(a.remove_task(task(0)), BTreeSet::from([split("a")]));
    assert!(a.remove_task(task(0)).is_empty());
    let err = a
        .assign(split("b"))
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(err.contains("no live source task"), "{err}");
}

#[test]
fn only_unknown_unended_splits_are_first_seen() {
    let known = offsets(&[("a", 3)]);
    let ended = BTreeSet::from([split("z")]);
    let seen = first_seen(
        &known,
        &ended,
        [split("c"), split("a"), split("z"), split("b"), split("c")],
    );
    assert_eq!(seen, vec![split("b"), split("c")]);
}

#[test]
fn a_split_reads_from_the_previous_end_else_its_recorded_start() {
    // R2: the recorded start is used once; afterwards the previous record's end wins.
    let previous_end = offsets(&[("a", 7), ("gone", 9)]);
    let resolved = offsets(&[("a", 1), ("b", 2)]);
    let ended = BTreeSet::from([split("gone")]);
    assert_eq!(
        read_starts(&previous_end, &resolved, &ended),
        offsets(&[("a", 7), ("b", 2)])
    );
}

#[test]
fn new_data_is_a_moved_end_a_new_split_or_the_first_epoch() {
    let starts = offsets(&[("a", 1), ("b", 2)]);
    let none = SplitOffsets::new();
    // Nothing moved.
    assert!(!has_new_data(false, &none, &starts, &starts));
    // Epoch 0 runs with an empty input (Spark batch 0).
    assert!(has_new_data(true, &none, &none, &none));
    // A moved end.
    assert!(has_new_data(
        false,
        &none,
        &starts,
        &offsets(&[("a", 1), ("b", 3)])
    ));
    // A new split is new data with no rows (its end equals its start).
    let new = offsets(&[("c", 0)]);
    let with_c = offsets(&[("a", 1), ("b", 2), ("c", 0)]);
    assert!(has_new_data(false, &new, &with_c, &with_c));
    // An end for a split with no start is new.
    assert!(has_new_data(false, &none, &starts, &with_c));
}

fn op(policy: NoDataEpoch, wm: i64) -> OperatorNoData {
    OperatorNoData {
        policy,
        input_watermark_us: wm,
    }
}

#[test]
fn no_data_epoch_per_policy() {
    let mut rule = NoDataRule::new(true, false);
    rule.ran();
    assert!(!rule.wants(&[op(NoDataEpoch::Never, 100)], 10));
    assert!(rule.wants(&[op(NoDataEpoch::Always, 0)], 10));
    assert!(rule.wants(&[op(NoDataEpoch::OnWatermarkAdvance, 11)], 10));
    assert!(!rule.wants(&[op(NoDataEpoch::OnWatermarkAdvance, 10)], 10));
    assert!(rule.wants(
        &[
            op(NoDataEpoch::Never, 0),
            op(NoDataEpoch::OnWatermarkAdvance, 20)
        ],
        10
    ));
    assert!(!rule.wants(&[], 10));
}

#[test]
fn no_data_epoch_off_by_conf_after_restart_and_after_once() {
    let always = [op(NoDataEpoch::Always, 0)];
    let mut off_conf = NoDataRule::new(false, false);
    off_conf.ran();
    assert!(!off_conf.wants(&always, 0));
    // A new run: none until an epoch ran in it.
    let mut restarted = NoDataRule::new(true, false);
    assert!(!restarted.wants(&always, 0));
    restarted.ran();
    // A retry in place keeps the same rule, so the flag stays.
    let retried = restarted.clone();
    assert!(retried.wants(&always, 0));
    let mut once = NoDataRule::new(true, true);
    once.ran();
    assert!(!once.wants(&always, 0));
}

#[test]
fn barrier_positions_group_units_per_split_in_unit_order() {
    let acks = [
        ack(
            1,
            vec![
                (split("a"), unit("a", 1), off(11)),
                (split("b"), unit("b", 0), off(20)),
            ],
        ),
        ack(0, vec![(split("a"), unit("a", 0), off(10))]),
        ack(2, Vec::new()),
    ];
    let got = barrier_positions(&acks).unwrap_or_default();
    assert_eq!(got.len(), 2);
    assert_eq!(
        got.get(&split("a")).cloned().unwrap_or_default(),
        vec![(unit("a", 0), off(10)), (unit("a", 1), off(11))]
    );
    assert_eq!(
        got.get(&split("b")).cloned().unwrap_or_default(),
        vec![(unit("b", 0), off(20))]
    );
}

#[test]
fn barrier_positions_refuse_a_unit_twice_or_under_another_split() {
    let twice = [
        ack(0, vec![(split("a"), unit("a", 0), off(1))]),
        ack(1, vec![(split("a"), unit("a", 0), off(2))]),
    ];
    let err = barrier_positions(&twice)
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(err.contains("two positions"), "{err}");
    let wrong = [ack(0, vec![(split("a"), unit("b", 0), off(1))])];
    let err = barrier_positions(&wrong)
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(err.contains("under split"), "{err}");
}

/// A replayed epoch's split goes back to the task that read it, never to one that is gone.
#[test]
fn a_split_is_placed_with_the_task_its_record_names() {
    let mut a = Assignment::new([task(0), task(1)]);
    assert_eq!(a.assign(split("a")).ok(), Some(task(0)));
    assert!(a.place(&split("a"), task(1)).is_ok());
    assert!(a.place(&split("b"), task(1)).is_ok());
    assert_eq!(a.splits_of(task(0)).count(), 0);
    assert_eq!(
        a.splits_of(task(1)).cloned().collect::<Vec<_>>(),
        vec![split("a"), split("b")]
    );
    assert!(a.place(&split("a"), task(2)).is_err());
    assert_eq!(a.owner(&split("a")), Some(task(1)));
}
