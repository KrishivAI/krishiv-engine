// SPDX-License-Identifier: Apache-2.0
//! Plan nodes to top-N specs, and the plans that are refused.

use std::collections::BTreeMap;

use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use krishiv_exec::SortKey;
use krishiv_exec::physical::{OperatorId, PhysNode, RangeNode, StreamDedupKey, StreamDedupTime};
use krishiv_exec::window::RankLike;
use krishiv_state::MemoryBackend;
use krishiv_types::DataType;

use super::*;

fn key(column: usize, field: Option<usize>, data_type: DataType) -> StreamDedupKey {
    StreamDedupKey {
        column,
        field,
        data_type,
    }
}

/// `rank() OVER (PARTITION BY k, t ORDER BY o DESC) <= 3` over `k BIGINT, t TIMESTAMP, o BIGINT`.
fn plan() -> StreamTopNPlan {
    StreamTopNPlan {
        operator_id: OperatorId(7),
        input: Box::new(PhysNode::Range(RangeNode {
            start: 0,
            end: 1,
            step: 1,
            num_slices: None,
            output: krishiv_plan::AttrId(0),
        })),
        partition_by: vec![
            key(0, None, DataType::Long),
            key(1, None, DataType::Timestamp),
        ],
        order_by: vec![SortKey {
            column: 2,
            descending: true,
            nulls_first: false,
        }],
        function: RankLike::Rank,
        limit: 3,
        retracts: true,
        time: Some(StreamDedupTime {
            column: 1,
            window: false,
        }),
        output: StreamTopNOutput::Changelog,
    }
}

fn lower(plan: &StreamTopNPlan) -> Result<StreamTopNSpec> {
    let timestamp = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let schema = Schema::new(vec![
        Field::new("k", ArrowType::Int64, true),
        Field::new("t", timestamp, true),
        Field::new("o", ArrowType::Int64, true),
    ]);
    let backend = Arc::new(MemoryBackend::new());
    let name = topn_state_name(plan, &schema)?;
    let layout = OperatorLayout::assign([name.as_str()], &BTreeMap::new(), &mut 6)?;
    topn_spec(plan, Arc::new(schema), backend, layout, None)
}

#[test]
fn a_plan_becomes_the_spec_of_its_operator() {
    let spec = lower(&plan()).unwrap();
    assert_eq!(spec.operator, StateOperatorId(7));
    let keys: Vec<_> = spec
        .partition_by
        .iter()
        .map(|k| (k.ordinal, k.field))
        .collect();
    assert_eq!(keys, [(0, None), (1, None)]);
    let order = spec.order_by[0];
    assert_eq!(
        (order.column, order.descending, order.nulls_first),
        (2, true, false)
    );
    assert!(matches!(spec.function, RankLike::Rank));
    assert_eq!((spec.limit, spec.retracts), (3, true));
    let time = spec.time.unwrap();
    assert_eq!((time.ordinal, time.window), (1, false));
    assert!(matches!(spec.output, TopNOutput::Changelog));
    StreamTopN::new(spec).unwrap();
}

#[test]
fn every_output_keeps_its_meaning() {
    for output in [
        StreamTopNOutput::Changelog,
        StreamTopNOutput::Complete,
        StreamTopNOutput::Append,
    ] {
        let spec = lower(&StreamTopNPlan { output, ..plan() }).unwrap();
        assert!(matches!(
            (output, spec.output),
            (StreamTopNOutput::Changelog, TopNOutput::Changelog)
                | (StreamTopNOutput::Complete, TopNOutput::Complete)
                | (StreamTopNOutput::Append, TopNOutput::Append)
        ));
    }
}

#[test]
fn a_plan_no_operator_can_run_is_refused() {
    let cases = [
        (StreamTopNPlan { limit: 0, ..plan() }, "of no rows"),
        (
            StreamTopNPlan {
                order_by: Vec::new(),
                ..plan()
            },
            "without an order",
        ),
        (
            StreamTopNPlan {
                time: None,
                output: StreamTopNOutput::Complete,
                ..plan()
            },
            "takes rows back, without an event time",
        ),
        (
            StreamTopNPlan {
                time: None,
                retracts: false,
                output: StreamTopNOutput::Append,
                ..plan()
            },
            "append mode without an event time",
        ),
        (
            StreamTopNPlan {
                partition_by: vec![key(0, None, DataType::Long)],
                ..plan()
            },
            "not a partition column",
        ),
    ];
    for (plan, expected) in cases {
        let error = lower(&plan).err().unwrap().to_string();
        assert!(error.contains(expected), "{error}");
    }
}
