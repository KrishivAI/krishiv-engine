// SPDX-License-Identifier: Apache-2.0
//! Plan nodes to join specs.

use arrow_schema::{DataType as ArrowType, Field, Fields, Schema, TimeUnit};
use krishiv_exec::FnPredicate;
use krishiv_exec::physical::{OperatorId, PhysNode, RangeNode, StreamJoinTime};
use krishiv_state::MemoryBackend;
use krishiv_types::stream::NoDataEpoch;

use super::super::symmetric::SymmetricJoin;
use crate::operator::StreamStateOp;
use krishiv_exec::physical::StreamJoinType;

use super::*;
use crate::state_layout::test_layout;

/// `k BIGINT, t` with `t` a timestamp or a window of them.
fn schema(window: bool) -> SchemaRef {
    let timestamp = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let time = if window {
        ArrowType::Struct(Fields::from(vec![
            Field::new("start", timestamp.clone(), true),
            Field::new("end", timestamp, true),
        ]))
    } else {
        timestamp
    };
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Int64, true),
        Field::new("t", time, true),
    ]))
}

fn side(window: bool, late: bool, keep_null: bool) -> StreamJoinSide {
    StreamJoinSide {
        input: Box::new(PhysNode::Range(RangeNode {
            start: 0,
            end: 1,
            step: 1,
            num_slices: None,
            output: krishiv_plan::AttrId(0),
        })),
        time: Some(StreamJoinTime {
            column: 1,
            window,
            late,
            keep_null,
        }),
        predicate: None,
    }
}

fn key(column: usize, field: Option<usize>, data_type: DataType) -> StreamJoinKey {
    let part = StreamJoinColumn { column, field };
    StreamJoinKey {
        left: part,
        right: part,
        data_type,
        null_safe: false,
    }
}

fn end(offset_us: i64, strict: bool) -> Option<StreamJoinEnd> {
    Some(StreamJoinEnd { offset_us, strict })
}

fn range(lower: Option<StreamJoinEnd>, upper: Option<StreamJoinEnd>) -> StreamJoinRange {
    StreamJoinRange { lower, upper }
}

/// Joined on `k`, with `r.t` in `[l.t, l.t + 10 s)`.
fn interval() -> StreamSymmetricJoinPlan {
    StreamSymmetricJoinPlan {
        operator_id: OperatorId(7),
        join_type: StreamJoinType::Inner,
        left: side(false, true, false),
        right: side(false, false, true),
        keys: vec![key(0, None, DataType::Long)],
        bound: StreamJoinBound::Time {
            left: range(end(-10_000_000, true), end(0, false)),
            right: range(end(0, false), end(10_000_000, true)),
        },
        residual: None,
    }
}

/// Joined on `k` and the window `t`, both its parts.
fn windows() -> StreamSymmetricJoinPlan {
    StreamSymmetricJoinPlan {
        left: side(true, true, false),
        right: side(true, true, false),
        keys: vec![
            key(0, None, DataType::Long),
            key(1, Some(0), DataType::Timestamp),
            key(1, Some(1), DataType::Timestamp),
        ],
        bound: StreamJoinBound::Key(2),
        ..interval()
    }
}

fn lower_with(
    plan: &StreamSymmetricJoinPlan,
    predicates: StreamJoinPredicates,
    conf: &[(&str, &str)],
) -> Result<SymmetricJoinSpec> {
    let window = |side: &StreamJoinSide| side.time.is_some_and(|t| t.window);
    let conf = conf
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let state = JoinState {
        backend: Arc::new(MemoryBackend::new()),
        layout: test_layout(&join_state_names(plan)?),
        restore: None,
        spill: None,
    };
    join_spec(
        plan,
        schema(window(&plan.left)),
        schema(window(&plan.right)),
        predicates,
        &conf,
        state,
    )
}

fn lower(plan: &StreamSymmetricJoinPlan) -> Result<SymmetricJoinSpec> {
    lower_with(plan, StreamJoinPredicates::default(), &[])
}

fn refused(plan: &StreamSymmetricJoinPlan, words: &str) {
    let error = lower(plan).expect_err("refused").to_string();
    assert!(error.contains(words), "{error}");
}

#[test]
fn an_interval_join_keeps_each_sides_range_time_and_keys() {
    let spec = lower(&interval()).expect("a spec");
    assert_eq!(spec.operator, StateOperatorId(7));
    let at = |offset_us, strict| TimeEnd { offset_us, strict };
    assert_eq!(
        spec.bounds,
        JoinStateBounds {
            left: SideBound::Interval {
                lower: at(-10_000_000, true),
                upper: at(0, false),
            },
            right: SideBound::Interval {
                lower: at(0, false),
                upper: at(10_000_000, true),
            },
        }
    );
    let (left, right) = (
        spec.left.time.expect("a time"),
        spec.right.time.expect("a time"),
    );
    assert!(left.ordinal == 1 && left.late && left.null == NullTime::Drop);
    assert!(right.ordinal == 1 && !right.late && right.null == NullTime::Keep);
    assert_eq!(spec.left.keys.len(), 1);
    assert_eq!(spec.bucket_us, None);

    // Spark expires a side by a time range only when both sides have a watermark, so nothing moves this join's state.
    let join = SymmetricJoin::new(spec).expect("a join");
    assert_eq!(join.no_data_epoch(), NoDataEpoch::Never);
    let mut plan = interval();
    plan.right = side(false, true, false);
    let join = SymmetricJoin::new(lower(&plan).expect("a spec")).expect("a join");
    assert_eq!(join.no_data_epoch(), NoDataEpoch::OnWatermarkAdvance);
}

#[test]
fn the_two_sides_keys_are_not_mixed_up() {
    let mut plan = interval();
    plan.keys[0].right.column = 1;
    plan.keys[0].null_safe = true;
    let spec = lower(&plan).expect("a spec");
    assert_eq!(
        (spec.left.keys[0].ordinal, spec.right.keys[0].ordinal),
        (0, 1)
    );
    assert!(spec.left.keys[0].null_safe && spec.right.keys[0].null_safe);
}

#[test]
fn a_window_join_is_bounded_by_the_windows_end() {
    let spec = lower(&windows()).expect("a spec");
    let bound = SideBound::KeyWatermark { ordinal: 2 };
    assert_eq!((spec.bounds.left, spec.bounds.right), (bound, bound));
    let fields: Vec<_> = spec.right.keys.iter().map(|k| k.field).collect();
    assert_eq!(fields, [None, Some(0), Some(1)]);
    SymmetricJoin::new(spec).expect("a join");
}

/// A struct with the fields of a window is an event time in any order of them: its time is its field `end`.
#[test]
fn a_struct_whose_end_comes_first_is_bounded_by_it() {
    let timestamp = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let of = |names: [&str; 2]| {
        let fields = names.map(|name| Field::new(name, timestamp.clone(), true));
        let time = ArrowType::Struct(Fields::from(fields.to_vec()));
        Arc::new(Schema::new(vec![
            Field::new("k", ArrowType::Int64, true),
            Field::new("t", time, true),
        ]))
    };
    let (turned, straight) = (of(["end", "start"]), of(["start", "end"]));
    let mut plan = windows();
    plan.bound = StreamJoinBound::Key(1);
    check_time_key(&plan, &turned, &turned).expect("bounded by the ends");
    for (left, right) in [
        (&straight, &straight),
        (&turned, &straight),
        (&straight, &turned),
    ] {
        let error = check_time_key(&plan, left, right).expect_err("one is a start");
        let error = error.to_string();
        assert!(
            error.contains("is not the event time of both sides"),
            "{error}"
        );
    }
}

#[test]
fn a_range_open_at_an_end_keeps_the_other() {
    let some = end(5, false);
    let at = TimeEnd {
        offset_us: 5,
        strict: false,
    };
    assert_eq!(
        side_bound(range(some, None)),
        SideBound::LowerOnly { lower: at }
    );
    assert_eq!(
        side_bound(range(None, some)),
        SideBound::UpperOnly { upper: at }
    );
    assert_eq!(side_bound(range(None, None)), SideBound::None);
}

#[test]
fn conditions_and_the_bucket_width_reach_the_spec() {
    let predicate = |keep: bool| -> Arc<dyn krishiv_exec::Predicate> {
        Arc::new(FnPredicate(move |batch: &arrow_array::RecordBatch| {
            Ok(arrow_array::BooleanArray::from(vec![
                keep;
                batch.num_rows()
            ]))
        }))
    };
    let (left, right, pair) = (predicate(true), predicate(false), predicate(true));
    let predicates = StreamJoinPredicates {
        left: Some(Arc::clone(&left)),
        right: Some(Arc::clone(&right)),
        residual: Some(Arc::clone(&pair)),
    };
    let conf = [("krishiv.stream.join.stateBucketMs", "2000")];
    let spec = lower_with(&interval(), predicates, &conf).expect("a spec");
    assert_eq!(spec.bucket_us, Some(2_000_000));
    let same = |got: &Option<Arc<dyn krishiv_exec::Predicate>>, want| {
        got.as_ref().is_some_and(|got| Arc::ptr_eq(got, want))
    };
    assert!(same(&spec.left.predicate, &left));
    assert!(same(&spec.right.predicate, &right));
    assert!(same(&spec.residual, &pair));
}

#[test]
fn a_key_that_is_not_the_event_time_of_both_sides_bounds_nothing() {
    let words = "is not the event time of both sides";
    // The window's start; a key that is no time; one side whose time is another column.
    for ordinal in [0, 1] {
        let mut plan = windows();
        plan.bound = StreamJoinBound::Key(ordinal);
        refused(&plan, words);
    }
    let mut plan = windows();
    if let Some(time) = &mut plan.right.time {
        time.column = 0;
    }
    refused(&plan, words);
    plan.right.time = None;
    refused(&plan, "an event time a side does not have");
}

#[test]
fn a_plan_without_keys_is_refused() {
    let mut plan = interval();
    plan.keys.clear();
    assert!(lower(&plan).is_err());
}

#[test]
fn the_join_type_is_the_plans() {
    let mut plan = interval();
    plan.join_type = StreamJoinType::LeftOuter;
    let spec = lower(&plan).expect("an outer join");
    assert_eq!(spec.join_type, StreamJoinType::LeftOuter);
}
