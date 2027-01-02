// SPDX-License-Identifier: Apache-2.0
//! How a plain aggregate plan node becomes the spec of its operator, and which plans are refused.

use arrow_schema::{DataType as ArrowType, Field, Schema};
use krishiv_exec::aggregate::AggregateExpr;
use krishiv_exec::physical::{AggregatePlan, OperatorId, PhysNode, RangeNode, StreamDedupTime};
use krishiv_state::MemoryBackend;

use super::*;
use crate::aggregate::StreamAggregate;
use crate::state_layout::test_layout;

fn plan(group_by: Vec<usize>, distinct: bool, output: AggregateOutput) -> StreamAggregatePlan {
    StreamAggregatePlan {
        input: Box::new(PhysNode::Range(RangeNode {
            start: 0,
            end: 1,
            step: 1,
            num_slices: None,
            output: krishiv_plan::AttrId(0),
        })),
        operator_id: OperatorId(7),
        aggregate: AggregatePlan {
            group_by,
            aggregates: vec![AggregateExpr::count_star("c")],
            distinct: vec![distinct],
            output,
            unsorted_map_keys_from: None,
            unique_keys: false,
            sorted_key: None,
        },
        time: None,
    }
}

fn lower(plan: &StreamAggregatePlan) -> Result<StreamAggregateSpec> {
    let input = Arc::new(Schema::new(vec![
        Field::new("v", ArrowType::Int32, true),
        Field::new("k", ArrowType::Utf8, true),
    ]));
    let eval = StreamAggregateEval {
        ansi: true,
        ..StreamAggregateEval::default()
    };
    let layout = test_layout(&[aggregate_state_name(plan, &input)?]);
    aggregate_spec(
        plan,
        input,
        StreamAggregateOutput::Complete,
        eval,
        Arc::new(MemoryBackend::new()),
        layout,
        None,
    )
}

#[test]
fn a_plan_node_becomes_the_spec_of_its_operator() {
    let spec = lower(&plan(vec![1, 0], false, AggregateOutput::Final)).expect("a spec");
    assert_eq!(spec.operator, StateOperatorId(7));
    assert_eq!(spec.key_types, [DataType::String, DataType::Integer]);
    assert_eq!(spec.output, StreamAggregateOutput::Complete);
    assert_eq!(spec.aggregate.group_by, [1, 0]);
    assert_eq!(spec.aggregate.unsorted_map_keys_from, usize::MAX);
    assert!(spec.aggregate.ansi && spec.restore.is_none());
    StreamAggregate::new(spec).expect("an operator");
}

#[test]
fn a_plan_the_planner_must_not_make_is_refused() {
    assert!(lower(&plan(vec![1], true, AggregateOutput::Final)).is_err());
    assert!(lower(&plan(vec![1], false, AggregateOutput::Partial)).is_err());
    assert!(lower(&plan(vec![2], false, AggregateOutput::Final)).is_err());
}

/// The plan names the event time by its input column, the operator by its place among the keys.
#[test]
fn the_event_time_is_found_among_the_grouping_keys() {
    let timed = |column, window| StreamAggregatePlan {
        time: Some(StreamDedupTime { column, window }),
        ..plan(vec![1, 0], false, AggregateOutput::Final)
    };
    for (column, window, key) in [(1, false, 0), (0, true, 1)] {
        let spec = lower(&timed(column, window)).expect("a spec");
        assert_eq!(spec.time, Some(StreamAggregateTime { key, window }));
    }
    assert!(lower(&timed(2, false)).is_err(), "no grouping key");
}
