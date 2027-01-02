// SPDX-License-Identifier: Apache-2.0
//! The state watermarks Spark 4.2 reports, from the stream-join golden (`tests/spark-golden/streaming/join`, the
//! `state watermark` cases): the watermark stands at 48 s, unless a case says otherwise.

use super::*;

const T0: i64 = 1_767_225_600_000_000;
const WM: i64 = T0 + 48 * S;
const S: i64 = 1_000_000;

fn both(left: SideBound, right: SideBound, wm: i64) -> [Option<i64>; 2] {
    let bounds = JoinStateBounds { left, right };
    [JoinSide::Left, JoinSide::Right].map(|side| state_watermark(&bounds, side, wm))
}

fn interval(lower: TimeEnd, upper: TimeEnd) -> SideBound {
    SideBound::Interval { lower, upper }
}

#[test]
fn strict_ends_expire_at_the_bound() {
    // l.t > r.t - 5s AND l.t < r.t + 15s
    let left = interval(TimeEnd::strict(-5 * S), TimeEnd::strict(15 * S));
    let right = interval(TimeEnd::strict(-15 * S), TimeEnd::strict(5 * S));
    assert_eq!(
        both(left, right, WM),
        [Some(1_767_225_643_000_000), Some(1_767_225_633_000_000)]
    );
    // l.t + 5s > r.t AND l.t < r.t + 10s
    let left = interval(TimeEnd::strict(-5 * S), TimeEnd::strict(10 * S));
    let right = interval(TimeEnd::strict(-10 * S), TimeEnd::strict(5 * S));
    assert_eq!(
        both(left, right, WM),
        [Some(1_767_225_643_000_000), Some(1_767_225_638_000_000)]
    );
}

#[test]
fn inclusive_ends_keep_one_millisecond_more() {
    // l.t BETWEEN r.t - 5s AND r.t + 15s
    let left = interval(TimeEnd::inclusive(-5 * S), TimeEnd::inclusive(15 * S));
    let right = interval(TimeEnd::inclusive(-15 * S), TimeEnd::inclusive(5 * S));
    assert_eq!(
        both(left, right, WM),
        [Some(1_767_225_642_999_000), Some(1_767_225_632_999_000)]
    );
    assert_eq!(both(left, right, 0), [Some(-5_001_000), Some(-15_001_000)]);
    // l.t >= r.t AND l.t <= r.t + 1min
    let left = interval(TimeEnd::inclusive(0), TimeEnd::inclusive(60 * S));
    let right = interval(TimeEnd::inclusive(-60 * S), TimeEnd::inclusive(0));
    assert_eq!(
        both(left, right, WM),
        [Some(1_767_225_647_999_000), Some(1_767_225_587_999_000)]
    );
}

#[test]
fn a_side_without_a_lower_end_never_expires() {
    // l.t > r.t - 8s
    let left = SideBound::LowerOnly {
        lower: TimeEnd::strict(-8 * S),
    };
    let right = SideBound::UpperOnly {
        upper: TimeEnd::strict(8 * S),
    };
    assert_eq!(both(left, right, WM), [Some(1_767_225_640_000_000), None]);
    // l.t < r.t + 8s
    assert_eq!(both(right, left, WM), [None, Some(1_767_225_640_000_000)]);
    assert_eq!(both(SideBound::None, SideBound::None, WM), [None, None]);
}

#[test]
fn a_watermark_key_expires_both_sides_at_the_watermark() {
    let key = SideBound::KeyWatermark { ordinal: 0 };
    assert_eq!(both(key, key, WM), [Some(WM), Some(WM)]);
}

#[test]
fn a_state_watermark_before_the_first_time_expires_nothing() {
    let lower = SideBound::LowerOnly {
        lower: TimeEnd::inclusive(-5),
    };
    // A row at `i64::MIN` is not expired: the exact state watermark lies before it.
    assert_eq!(both(lower, lower, i64::MIN), [None; 2]);
    let first = i64::MIN + 1_005;
    assert_eq!(both(lower, lower, first - 1), [None; 2]);
    assert_eq!(both(lower, lower, first), [Some(i64::MIN); 2]);
}

#[test]
fn a_state_watermark_past_the_last_time_leaves_the_rows_without_one() {
    let lower = SideBound::LowerOnly {
        lower: TimeEnd::strict(5),
    };
    assert_eq!(both(lower, lower, i64::MAX - 1), [Some(i64::MAX - 1); 2]);
}

#[test]
fn a_probe_reads_exactly_the_matching_times() {
    let b = interval(TimeEnd::strict(-5), TimeEnd::inclusive(15));
    assert_eq!(b.probe_range(100), Some((96, 115)));
    let open = SideBound::LowerOnly {
        lower: TimeEnd::inclusive(-5),
    };
    assert_eq!(open.probe_range(100), Some((95, i64::MAX)));
    assert_eq!(open.probe_range(i64::MIN), Some((i64::MIN, i64::MAX)));
    assert_eq!(SideBound::None.probe_range(3), Some((i64::MIN, i64::MAX)));
    // l.t > r.t AND l.t < r.t matches nothing.
    let empty = interval(TimeEnd::strict(0), TimeEnd::strict(0));
    assert_eq!(empty.probe_range(7), None);
    let past = interval(TimeEnd::strict(0), TimeEnd::inclusive(9));
    assert_eq!(past.probe_range(i64::MAX), None);
}

#[test]
fn a_stored_row_past_its_state_watermark_is_out_of_every_later_probe() {
    for lower in [TimeEnd::strict(-5_000), TimeEnd::inclusive(-5_000)] {
        let side = SideBound::LowerOnly { lower };
        let [Some(expired), _] = both(side, side, 100_000) else {
            panic!("a lower end expires")
        };
        // The first row that is not late is one microsecond above the watermark.
        let (from, _) = side.probe_range(100_001).expect("not empty");
        assert!(from > expired);
    }
}

#[test]
fn a_key_first_row_expires_with_its_sides_state_watermark() {
    let lower_only = |lower| SideBound::LowerOnly { lower };
    let upper_only = |upper| SideBound::UpperOnly { upper };
    for lower in [
        TimeEnd::strict(-8 * S),
        TimeEnd::inclusive(-8 * S),
        TimeEnd::inclusive(3 * S),
    ] {
        let bounds = JoinStateBounds {
            left: lower_only(lower),
            right: upper_only(TimeEnd::strict(8 * S)),
        };
        let Some([Some(offset), None]) = key_first_expiry(&bounds, true) else {
            panic!("only the left side expires");
        };
        // The last row the watermark expires is the last one at or below the state watermark.
        let expired = state_watermark(&bounds, JoinSide::Left, WM).expect("a state watermark");
        assert_eq!(expired + offset, WM, "{lower:?}");
        // As in Spark, one watermark expires nothing.
        assert_eq!(key_first_expiry(&bounds, false), Some([None, None]));
    }
}

#[test]
fn only_a_join_that_both_watermarks_bound_has_buckets() {
    let end = TimeEnd::inclusive(5 * S);
    let interval = JoinStateBounds {
        left: interval(TimeEnd::inclusive(-5 * S), end),
        right: interval(TimeEnd::inclusive(-5 * S), end),
    };
    assert_eq!(key_first_expiry(&interval, true), None);
    assert_eq!(key_first_expiry(&interval, false), Some([None, None]));
    let key = SideBound::KeyWatermark { ordinal: 0 };
    let key = JoinStateBounds {
        left: key,
        right: key,
    };
    assert_eq!(key_first_expiry(&key, false), None);
    let none = JoinStateBounds {
        left: SideBound::None,
        right: SideBound::None,
    };
    assert_eq!(key_first_expiry(&none, true), Some([None, None]));
}
