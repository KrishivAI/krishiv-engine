// SPDX-License-Identifier: Apache-2.0
//! Watermark propagation through plans, after Spark 4.2.0's `PropagateWatermarkSimulator`.

use krishiv_types::stream::WatermarkView;

use super::{OutputWatermark, PropNode, operator_views};

const SEC: i64 = 1_000_000;

fn source() -> PropNode {
    PropNode::Pass(vec![])
}

fn wm(child: PropNode) -> PropNode {
    PropNode::Watermark(vec![child])
}

fn agg(id: u32, child: PropNode) -> PropNode {
    PropNode::Stateful {
        id,
        output: OutputWatermark::Input,
        children: vec![child],
    }
}

const VIEW: WatermarkView = WatermarkView {
    for_late_events_us: 5 * SEC,
    for_eviction_us: 9 * SEC,
};

#[test]
fn chained_aggregates_both_see_the_global_view() {
    // Golden run `chained-append`: the outer aggregate filters with the same value.
    let plan = agg(1, PropNode::Pass(vec![agg(0, wm(source()))]));
    let views = operator_views(&plan, VIEW).unwrap();
    assert_eq!(views.len(), 2);
    assert_eq!(views[&0], VIEW);
    assert_eq!(views[&1], VIEW);
}

#[test]
fn a_union_of_two_watermarks_takes_the_global_value() {
    let plan = agg(0, PropNode::Pass(vec![wm(source()), wm(source())]));
    assert_eq!(operator_views(&plan, VIEW).unwrap()[&0], VIEW);
}

#[test]
fn an_operator_without_a_watermark_below_gets_zero() {
    // A union with a side lacking a watermark still takes the side that has one.
    let union = agg(0, PropNode::Pass(vec![wm(source()), source()]));
    assert_eq!(operator_views(&union, VIEW).unwrap()[&0], VIEW);
    let none = agg(3, source());
    assert_eq!(
        operator_views(&none, VIEW).unwrap()[&3],
        WatermarkView::both(0)
    );
}

#[test]
fn an_operator_that_outputs_nothing_hides_the_watermark_from_those_above() {
    let inner = PropNode::Stateful {
        id: 0,
        output: OutputWatermark::Nothing,
        children: vec![wm(source())],
    };
    let views = operator_views(&agg(1, inner), VIEW).unwrap();
    assert_eq!(views[&0], VIEW);
    assert_eq!(views[&1], WatermarkView::both(0));
}

#[test]
fn a_zero_global_value_is_not_propagated() {
    // A second watermark above the first is refused only once a value is pushed.
    let plan = agg(0, wm(agg(1, wm(source()))));
    let views = operator_views(&plan, WatermarkView::both(0)).unwrap();
    assert_eq!(views[&0], WatermarkView::both(0));
    assert_eq!(views[&1], WatermarkView::both(0));
    let first = WatermarkView {
        for_late_events_us: 0,
        for_eviction_us: SEC,
    };
    let err = operator_views(&plan, first).unwrap_err();
    assert_eq!(err.error_class().name(), "_LEGACY_ERROR_TEMP_3076");
    assert!(
        err.to_string()
            .contains("spark.sql.streaming.statefulOperator.allowMultiple"),
        "{err}"
    );
}

#[test]
fn late_and_eviction_values_are_propagated_separately() {
    let plan = agg(0, wm(source()));
    let first = WatermarkView {
        for_late_events_us: 0,
        for_eviction_us: 2 * SEC,
    };
    assert_eq!(operator_views(&plan, first).unwrap()[&0], first);
}

#[test]
fn a_negative_value_is_clamped_to_zero() {
    let plan = agg(0, wm(source()));
    assert_eq!(
        operator_views(&plan, WatermarkView::both(-SEC)).unwrap()[&0],
        WatermarkView::both(0)
    );
}
