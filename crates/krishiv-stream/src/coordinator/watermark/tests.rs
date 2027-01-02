// SPDX-License-Identifier: Apache-2.0
//! Tests of the coordinator's watermark tracker (S2 R6, R7; T8, T9).

use std::collections::BTreeMap;

use krishiv_exec::exchange::stream::InputState;
use krishiv_types::stream::{EpochId, TaskId, WatermarkId, WatermarkView};

use super::{MultipleWatermarkPolicy, START_WATERMARK_MS, TaskAck, WatermarkTracker};
use crate::ack::{BarrierAck, EventTimeStats};

const A: WatermarkId = WatermarkId(0);
const B: WatermarkId = WatermarkId(1);
const S: i64 = 1_000; // one second in ms
const S_US: i64 = 1_000_000;

fn ack(partition: u32) -> BarrierAck {
    BarrierAck {
        epoch: EpochId(0),
        generation: 0,
        task: TaskId {
            fragment: 0,
            partition,
        },
        source_positions: Vec::new(),
        event_time: Vec::new(),
        watermarks: Vec::new(),
        split_watermarks: Vec::new(),
        ended_splits: Vec::new(),
        new_splits: Vec::new(),
        state: Vec::new(),
        prepared: Vec::new(),
        rows_in: 0,
        rows_out: 0,
        late_rows: Vec::new(),
        key_load: Vec::new(),
        future_rows: Vec::new(),
        bad_records: 0,
        source_gaps: Vec::new(),
        source_requests: Vec::new(),
    }
}

/// An epoch-batched ack whose rows for `id` have these event times, microseconds.
fn rows(partition: u32, id: WatermarkId, times_us: &[i64]) -> BarrierAck {
    let mut stats = EventTimeStats::EMPTY;
    for t in times_us {
        stats.add(*t);
    }
    let mut a = ack(partition);
    a.event_time.push((id, stats));
    a
}

/// A continuous ack: the hosted assigner of `id` at `value_us` in `state`.
fn assigner(partition: u32, id: WatermarkId, value_us: i64, state: InputState) -> BarrierAck {
    let mut a = ack(partition);
    a.watermarks.push((id, value_us, state));
    a
}

fn live(acks: &[BarrierAck]) -> Vec<TaskAck<'_>> {
    acks.iter()
        .map(|ack| TaskAck { ack, ended: false })
        .collect()
}

fn batched(policy: MultipleWatermarkPolicy, delays: &[(WatermarkId, i64)]) -> WatermarkTracker {
    WatermarkTracker::epoch_batched(policy, delays.iter().copied().collect())
}

#[test]
fn policy_names_ignore_case_like_spark() {
    assert_eq!(
        MultipleWatermarkPolicy::from_conf("MIN"),
        Some(MultipleWatermarkPolicy::Min)
    );
    assert_eq!(
        MultipleWatermarkPolicy::from_conf("Max"),
        Some(MultipleWatermarkPolicy::Max)
    );
    assert_eq!(MultipleWatermarkPolicy::from_conf("avg"), None);
    assert_eq!(
        MultipleWatermarkPolicy::default(),
        MultipleWatermarkPolicy::Min
    );
}

/// T8, r1's case: two tasks host one id with delay 10 s; max event times 100 s and 40 s give 90 s
/// (Spark's max over partitions), not 30 s (a min over tasks).
#[test]
fn epoch_batched_takes_the_max_over_tasks_minus_the_delay() {
    let mut t = batched(MultipleWatermarkPolicy::Min, &[(A, 10 * S)]);
    let acks = [
        rows(0, A, &[100 * S_US, 7 * S_US]),
        rows(1, A, &[40 * S_US]),
    ];
    t.observe(&live(&acks)).unwrap();
    assert_eq!(t.global_ms(), 90 * S);
    assert_eq!(t.per_id_us(), BTreeMap::from([(A, 90 * S_US)]));
    // Records: the first holds the start value for late rows, the next one the previous eviction.
    assert_eq!(
        t.next_record_view(),
        WatermarkView {
            for_late_events_us: 0,
            for_eviction_us: 90 * S_US
        }
    );
    let acks = [rows(0, A, &[120 * S_US])];
    t.observe(&live(&acks)).unwrap();
    assert_eq!(
        t.next_record_view(),
        WatermarkView {
            for_late_events_us: 90 * S_US,
            for_eviction_us: 110 * S_US
        }
    );
}

/// A row of 2099 closes no window when future rows are ignored, and moves the watermark to the
/// limit at most when they are capped.
#[test]
fn a_future_row_moves_the_watermark_no_further_than_its_limit() {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow_array::{RecordBatch, TimestampMicrosecondArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use krishiv_types::batch::Batch;

    use crate::future_rows::{EventTimeGuard, FutureRowsAction, FutureRowsPolicy};
    use crate::late::EventTimeColumn;

    const NOW: i64 = 1_798_156_800 * S_US;
    const YEAR_2099: i64 = 4_070_908_800 * S_US;
    let limit = |action| {
        Some(FutureRowsPolicy {
            max_ahead: Duration::from_secs(60),
            action,
        })
    };
    let schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Microsecond, None),
        true,
    )]));
    for (policy, watermark_us) in [
        (None, YEAR_2099 - 10 * S_US),
        (limit(FutureRowsAction::Ignore), NOW - 10 * S_US),
        (limit(FutureRowsAction::SideOutput), NOW - 10 * S_US),
        (limit(FutureRowsAction::Cap), NOW + 50 * S_US),
    ] {
        let times = Arc::new(TimestampMicrosecondArray::from(vec![NOW, YEAR_2099]));
        let rows = Batch::new(RecordBatch::try_new(Arc::clone(&schema), vec![times]).unwrap());
        let guard = EventTimeGuard {
            watermark: A,
            column: EventTimeColumn::Timestamp(0),
            policy,
        };
        let mut a = ack(0);
        a.event_time
            .push((A, guard.judge(rows, NOW).unwrap().stats));
        let mut t = batched(MultipleWatermarkPolicy::Min, &[(A, 10 * S)]);
        t.observe(&live(&[a])).unwrap();
        assert_eq!(
            t.per_id_us(),
            BTreeMap::from([(A, watermark_us)]),
            "{policy:?}"
        );
    }
}

/// T8: a task without rows for three epochs does not hold the id back, and an epoch with only older
/// rows does not move it down.
#[test]
fn epoch_batched_keeps_a_value_only_when_it_grows() {
    let mut t = batched(MultipleWatermarkPolicy::Min, &[(A, 0)]);
    for (epoch, max_s) in [(0, 50), (1, 60), (2, 30)] {
        let mut busy = rows(0, A, &[max_s * S_US]);
        busy.epoch = EpochId(epoch);
        let idle = ack(1);
        t.observe(&live(&[busy, idle])).unwrap();
    }
    assert_eq!(t.global_ms(), 60 * S);
    assert_eq!(t.per_id_us(), BTreeMap::from([(A, 60 * S_US)]));
}

/// An id never seen counts as 0 under `min`, so it holds the global at the start value; under
/// `max` the other id sets it.
#[test]
fn an_unseen_id_counts_as_zero() {
    let acks = [rows(0, B, &[70 * S_US])];
    let mut min = batched(MultipleWatermarkPolicy::Min, &[(A, 0), (B, 0)]);
    min.observe(&live(&acks)).unwrap();
    assert_eq!(min.global_ms(), START_WATERMARK_MS);
    assert_eq!(min.per_id_us(), BTreeMap::from([(B, 70 * S_US)]));
    let mut max = batched(MultipleWatermarkPolicy::Max, &[(A, 0), (B, 0)]);
    max.observe(&live(&acks)).unwrap();
    assert_eq!(max.global_ms(), 70 * S);
}

/// Pre-1970 event times floor to milliseconds (Spark's `microsToMillis`) and never move the
/// global below its start value.
#[test]
fn pre_1970_rows_floor_and_do_not_lower_the_global() {
    let mut t = batched(MultipleWatermarkPolicy::Min, &[(A, 0)]);
    t.observe(&live(&[rows(0, A, &[-1_500])])).unwrap();
    assert_eq!(t.per_id_us(), BTreeMap::from([(A, -2_000)]));
    assert_eq!(t.global_ms(), START_WATERMARK_MS);
}

#[test]
fn an_unknown_id_is_an_internal_error() {
    let mut t = batched(MultipleWatermarkPolicy::Min, &[(A, 0)]);
    let err = t.observe(&live(&[rows(3, B, &[S_US])])).unwrap_err();
    assert!(err.to_string().contains("unknown watermark id 1"), "{err}");
    let mut c = WatermarkTracker::continuous([A]);
    let err = c
        .observe(&live(&[assigner(0, B, S_US, InputState::Active)]))
        .unwrap_err();
    assert!(err.to_string().contains("unknown watermark id 1"), "{err}");
}

/// A query without watermark operators leaves the global where it is (Spark returns early).
#[test]
fn no_watermark_operator_keeps_the_global() {
    let mut t = batched(MultipleWatermarkPolicy::Min, &[]);
    t.observe(&live(&[ack(0)])).unwrap();
    assert_eq!(t.global_ms(), START_WATERMARK_MS);
    assert!(t.per_id_us().is_empty());
}

/// T9: two restarts with policy `min`; A is silent after the first. Each restart seeds only the
/// global (60 s from the manifest), so A counts as 0 and the global stays 60 s: not 90 s (A's old
/// value carried over) and not 0 (the global reset).
#[test]
fn restarts_seed_only_the_global() {
    let mut t = batched(MultipleWatermarkPolicy::Min, &[(A, 0), (B, 10 * S)]);
    t.observe(&live(&[
        rows(0, A, &[60 * S_US]),
        rows(1, B, &[100 * S_US]),
    ]))
    .unwrap();
    assert_eq!(t.global_ms(), 60 * S);
    let record = t.next_record_view();
    let manifest_global = t.global_ms();
    // The manifest holds the global under both ids, not B's own 90 s.
    assert_eq!(
        t.manifest_values(),
        BTreeMap::from([(A, 60 * S_US), (B, 60 * S_US)])
    );

    let mut newest = record;
    for b_max_s in [130, 160] {
        let mut restarted = batched(MultipleWatermarkPolicy::Min, &[(A, 0), (B, 10 * S)]);
        restarted.restore(newest, manifest_global);
        assert!(restarted.per_id_us().is_empty());
        restarted
            .observe(&live(&[rows(1, B, &[b_max_s * S_US])]))
            .unwrap();
        assert_eq!(restarted.global_ms(), 60 * S);
        newest = restarted.next_record_view();
        assert_eq!(newest, WatermarkView::both(60 * S_US));
    }
}

/// R7: the seed is the larger of the newest record's eviction value and the manifest's global;
/// a manifest without one (`i64::MIN`) leaves the record's value.
#[test]
fn restore_takes_the_larger_seed() {
    let record = WatermarkView {
        for_late_events_us: 10 * S_US,
        for_eviction_us: 20 * S_US,
    };
    let mut t = batched(MultipleWatermarkPolicy::Min, &[(A, 0)]);
    t.restore(record, 25 * S);
    assert_eq!(t.global_ms(), 25 * S);
    assert_eq!(
        t.next_record_view(),
        WatermarkView {
            for_late_events_us: 20 * S_US,
            for_eviction_us: 25 * S_US
        }
    );
    let mut t = batched(MultipleWatermarkPolicy::Min, &[(A, 0)]);
    t.restore(record, i64::MIN);
    assert_eq!(t.global_ms(), 20 * S);
    let mut c = WatermarkTracker::continuous([A]);
    c.restore(WatermarkView::both(-1_500), i64::MIN);
    assert_eq!(c.global_ms(), -2);
}

/// T8, continuous: one of two tasks is idle for three epochs; the active one moves the id, and when
/// both are idle the old value stays.
#[test]
fn continuous_leaves_idle_tasks_out_of_the_min() {
    let mut t = WatermarkTracker::continuous([A]);
    t.observe(&live(&[
        assigner(0, A, 20 * S_US, InputState::Active),
        assigner(1, A, 10 * S_US, InputState::Active),
    ]))
    .unwrap();
    assert_eq!(t.global_ms(), 10 * S);
    for s in [30, 40, 50] {
        t.observe(&live(&[
            assigner(0, A, s * S_US, InputState::Active),
            assigner(1, A, 10 * S_US, InputState::Idle),
        ]))
        .unwrap();
        assert_eq!(t.global_ms(), s * S);
    }
    t.observe(&live(&[
        assigner(0, A, 90 * S_US, InputState::Idle),
        assigner(1, A, 90 * S_US, InputState::Idle),
    ]))
    .unwrap();
    assert_eq!(t.global_ms(), 50 * S);
    assert_eq!(t.next_record_view(), WatermarkView::both(50 * S_US));
    // A paused task still counts.
    t.observe(&live(&[
        assigner(0, A, 80 * S_US, InputState::Active),
        assigner(1, A, 60 * S_US, InputState::Paused),
    ]))
    .unwrap();
    assert_eq!(t.global_ms(), 60 * S);
}

/// Continuous: an ended task is left out; a counted task without a value keeps the id unset, so the
/// global waits for every id.
#[test]
fn continuous_waits_for_every_id_and_skips_ended_tasks() {
    let mut t = WatermarkTracker::continuous([A, B]);
    let a_only = [
        assigner(0, A, 30 * S_US, InputState::Active),
        assigner(1, B, i64::MIN, InputState::Active),
    ];
    t.observe(&live(&a_only)).unwrap();
    assert_eq!(t.per_id_us(), BTreeMap::from([(A, 30 * S_US)]));
    assert_eq!(t.global_ms(), START_WATERMARK_MS);

    let ended = assigner(2, B, 5 * S_US, InputState::Active);
    let both = [
        assigner(0, A, 40 * S_US, InputState::Active),
        assigner(1, B, 20 * S_US, InputState::Active),
    ];
    let mut acks = live(&both);
    acks.push(TaskAck {
        ack: &ended,
        ended: true,
    });
    t.observe(&acks).unwrap();
    assert_eq!(t.global_ms(), 20 * S);
    // A lower value later never moves an id or the global down.
    t.observe(&live(&[
        assigner(0, A, 10 * S_US, InputState::Active),
        assigner(1, B, 15 * S_US, InputState::Active),
    ]))
    .unwrap();
    assert_eq!(t.global_ms(), 20 * S);
    assert_eq!(
        t.per_id_us(),
        BTreeMap::from([(A, 40 * S_US), (B, 20 * S_US)])
    );
}

/// T3-style property: over pseudo-random epochs the global and every record's eviction value never
/// go down, and each record's late value is the previous record's eviction value.
#[test]
fn the_global_never_regresses() {
    let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = move |bound: i64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        #[expect(clippy::cast_possible_wrap, reason = "bounded below by the modulus")]
        let v = (seed % 200) as i64;
        v * bound - 100 * bound
    };
    for policy in [MultipleWatermarkPolicy::Min, MultipleWatermarkPolicy::Max] {
        let mut t = batched(policy, &[(A, 5 * S), (B, 0)]);
        let mut c = WatermarkTracker::continuous([A, B]);
        let (mut last, mut last_c) = (t.next_record_view(), c.next_record_view());
        for _ in 0..200 {
            let acks = [
                rows(0, A, &[next(S_US)]),
                rows(1, B, &[next(S_US), next(S_US)]),
            ];
            t.observe(&live(&acks)).unwrap();
            let state = if next(1) > 0 {
                InputState::Active
            } else {
                InputState::Idle
            };
            let cont = [
                assigner(0, A, next(1_000) * 1_000, state),
                assigner(1, B, next(1_000) * 1_000, InputState::Active),
            ];
            c.observe(&live(&cont)).unwrap();
            let (view, view_c) = (t.next_record_view(), c.next_record_view());
            assert!(view.for_eviction_us >= last.for_eviction_us);
            assert_eq!(view.for_late_events_us, last.for_eviction_us);
            assert!(view_c.for_eviction_us >= last_c.for_eviction_us);
            (last, last_c) = (view, view_c);
        }
    }
}
